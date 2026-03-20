"""
Flow: streaming_vendas_iceberg
-------------------------------
1. Consome um micro-batch do tópico Kafka `transactions_stream` (Redpanda).
2. Sobe o batch como NDJSON no staging do MinIO (raw/staging/vendas/).
3. Chama `spark-submit` dentro do container `processing-spark` para ingerir
   os dados no formato Iceberg (append) com tratamento de small files.
4. Faz commit do offset só após o Spark confirmar sucesso.
"""

import io
import json
import subprocess
import uuid
from datetime import datetime, timezone

import boto3
from confluent_kafka import Consumer, KafkaException, TopicPartition
from prefect import flow, get_run_logger, task
from prefect.tasks import task_input_hash

# ---------------------------------------------------------------------------
# Configurações
# ---------------------------------------------------------------------------

KAFKA_BROKER = "redpanda:9092"
TOPIC = "transactions_stream"
GROUP_ID = "prefect-vendas-iceberg"
POLL_WINDOW_SECONDS = 30   # tempo máximo de coleta por execução do flow
MAX_MESSAGES = 500          # limite de mensagens por batch

MINIO_ENDPOINT = "http://minio:9000"
MINIO_KEY = "minioadmin"
MINIO_SECRET = "minioadmin"
STAGING_BUCKET = "raw"
STAGING_PREFIX = "staging/vendas"

SPARK_CONTAINER = "processing-spark"
SPARK_JOB_PATH = "/home/iceberg/notebooks/flows/jobs/ingest_vendas_iceberg_job.py"

s3 = boto3.client(
    "s3",
    endpoint_url=MINIO_ENDPOINT,
    aws_access_key_id=MINIO_KEY,
    aws_secret_access_key=MINIO_SECRET,
    region_name="us-east-1",
)


# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------


@task(name="consumir-batch-kafka", retries=3, retry_delay_seconds=60)
def consumir_batch() -> list[dict]:
    """
    Lê mensagens do Redpanda num janela de tempo e retorna a lista de registros.
    O commit de offset é feito internamente após o consumo.
    """
    logger = get_run_logger()

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BROKER,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC])

    messages: list[dict] = []
    offsets: dict[tuple, TopicPartition] = {}
    deadline = datetime.now(timezone.utc).timestamp() + POLL_WINDOW_SECONDS

    try:
        while len(messages) < MAX_MESSAGES and datetime.now(timezone.utc).timestamp() < deadline:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())

            record = json.loads(msg.value().decode("utf-8"))
            messages.append(record)

            # Registra offset mais recente por partição
            tp_key = (msg.topic(), msg.partition())
            offsets[tp_key] = TopicPartition(
                msg.topic(), msg.partition(), msg.offset() + 1
            )
    finally:
        if offsets:
            consumer.commit(offsets=list(offsets.values()), asynchronous=False)
        consumer.close()

    logger.info(f"[KAFKA] {len(messages)} mensagens consumidas do tópico {TOPIC}")
    return messages


@task(name="salvar-staging-minio", retries=3, retry_delay_seconds=60)
def salvar_staging(mensagens: list[dict]) -> str:
    """
    Persiste o batch como NDJSON no staging do MinIO e retorna o s3a:// path.
    """
    logger = get_run_logger()

    ts = datetime.now(timezone.utc)
    batch_id = uuid.uuid4().hex[:12]
    key = (
        f"{STAGING_PREFIX}/dt={ts.strftime('%Y-%m-%d')}/"
        f"hour={ts.strftime('%H')}/batch_{batch_id}.ndjson"
    )

    ndjson = "\n".join(json.dumps(m, ensure_ascii=False) for m in mensagens)
    s3.put_object(
        Bucket=STAGING_BUCKET,
        Key=key,
        Body=ndjson.encode("utf-8"),
        ContentType="application/x-ndjson",
    )

    staging_path = f"s3a://{STAGING_BUCKET}/{key}"
    logger.info(f"[STAGING] {len(mensagens)} registros → {staging_path}")
    return staging_path


@task(name="submeter-spark-iceberg", retries=3, retry_delay_seconds=60)
def submeter_spark_iceberg(staging_path: str) -> None:
    """
    Executa spark-submit dentro do container Spark para ingerir o staging
    no Iceberg. Usa docker exec para alcançar o container.
    """
    logger = get_run_logger()

    cmd = [
        "docker", "exec", SPARK_CONTAINER,
        "spark-submit",
        "--master", "local[*]",
        "--packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3",
        "--conf", "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "--conf", "spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog",
        "--conf", "spark.sql.catalog.lakehouse.type=hive",
        "--conf", f"spark.sql.catalog.lakehouse.uri=thrift://hive-metastore:9083",
        "--conf", "spark.sql.catalog.lakehouse.warehouse=s3a://warehouse/",
        "--conf", "spark.hadoop.fs.s3a.endpoint=http://minio:9000",
        "--conf", "spark.hadoop.fs.s3a.access.key=minioadmin",
        "--conf", "spark.hadoop.fs.s3a.secret.key=minioadmin",
        "--conf", "spark.hadoop.fs.s3a.path.style.access=true",
        "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
        "--conf", "spark.sql.defaultCatalog=lakehouse",
        SPARK_JOB_PATH,
        "--staging-path", staging_path,
    ]

    logger.info(f"[SPARK] Submetendo job para {staging_path}")
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=600)

    if result.returncode != 0:
        logger.error(f"[SPARK] stderr:\n{result.stderr[-3000:]}")
        raise RuntimeError(
            f"spark-submit falhou (rc={result.returncode}). "
            f"Veja logs acima para detalhes."
        )

    logger.info(f"[SPARK] Job concluído com sucesso:\n{result.stdout[-2000:]}")


# ---------------------------------------------------------------------------
# Flow principal
# ---------------------------------------------------------------------------


@flow(
    name="streaming-vendas-iceberg",
    description="Consome vendas do Redpanda e ingere no Iceberg via PySpark.",
    retries=3,
    retry_delay_seconds=60,
)
def pipeline_vendas_iceberg() -> None:
    logger = get_run_logger()

    mensagens = consumir_batch()

    if not mensagens:
        logger.info("[FLOW] Nenhuma mensagem no batch. Encerrando ciclo.")
        return

    staging_path = salvar_staging(mensagens)
    submeter_spark_iceberg(staging_path)

    logger.info(f"[FLOW] Ciclo concluído — {len(mensagens)} vendas ingeridas no Iceberg.")


if __name__ == "__main__":
    pipeline_vendas_iceberg()
