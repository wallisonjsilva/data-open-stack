"""
Flow Prefect: ingest_cadastros_bronze
--------------------------------------
Orquestra a ingestão dos JSONs de clientes e vendedores do bucket `raw`
para tabelas Iceberg na camada bronze, via spark-submit no container
processing-spark.

Origem:
  s3a://raw/batch/clientes/dt=YYYY-MM-DD/hour=HH/{id}.json
  s3a://raw/batch/vendedores/dt=YYYY-MM-DD/hour=HH/{id}.json

Destino Iceberg:
  lakehouse.bronze.clientes
  lakehouse.bronze.vendedores

Dados gravados sem nenhum tratamento (append only).
Small files mitigados por coalesce + compactação periódica.
"""

import subprocess

from prefect import flow, get_run_logger, task

# ---------------------------------------------------------------------------
# Configurações
# ---------------------------------------------------------------------------

SPARK_CONTAINER = "processing-spark"
SPARK_JOB_PATH = "/home/iceberg/notebooks/flows/jobs/ingest_cadastros_bronze_job.py"


# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------


@task(name="spark-submit-cadastros-bronze", retries=3, retry_delay_seconds=120)
def submeter_spark_cadastros() -> None:
    """Executa spark-submit no container Spark para ingestão raw → bronze."""
    logger = get_run_logger()

    cmd = [
        "docker", "exec", SPARK_CONTAINER,
        "spark-submit",
        "--master", "local[*]",
        "--conf", "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "--conf", "spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog",
        "--conf", "spark.sql.catalog.lakehouse.type=hive",
        "--conf", "spark.sql.catalog.lakehouse.uri=thrift://hive-metastore:9083",
        "--conf", "spark.sql.catalog.lakehouse.warehouse=s3a://warehouse/",
        "--conf", "spark.hadoop.fs.s3a.endpoint=http://minio:9000",
        "--conf", "spark.hadoop.fs.s3a.access.key=minioadmin",
        "--conf", "spark.hadoop.fs.s3a.secret.key=minioadmin",
        "--conf", "spark.hadoop.fs.s3a.path.style.access=true",
        "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
        "--conf", "spark.sql.defaultCatalog=lakehouse",
        SPARK_JOB_PATH,
    ]

    logger.info("[SPARK] Submetendo job ingest_cadastros_bronze_job.py")
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=600)

    if result.returncode != 0:
        logger.error(f"[SPARK] stderr:\n{result.stderr[-3000:]}")
        raise RuntimeError(
            f"spark-submit falhou (rc={result.returncode}). Veja logs acima."
        )

    logger.info(f"[SPARK] Job concluído:\n{result.stdout[-2000:]}")


# ---------------------------------------------------------------------------
# Flow
# ---------------------------------------------------------------------------


@flow(
    name="ingest-cadastros-bronze",
    description=(
        "Lê JSONs de clientes e vendedores do bucket raw (gerados pelo "
        "batch_generator) e faz append nas tabelas Iceberg bronze sem "
        "nenhum tratamento. Mitiga small files com coalesce + compactação."
    ),
    retries=2,
    retry_delay_seconds=120,
)
def pipeline_cadastros_bronze() -> None:
    logger = get_run_logger()
    logger.info("[FLOW] Iniciando ingestão cadastros raw → bronze")

    submeter_spark_cadastros()

    logger.info("[FLOW] Ingestão de cadastros concluída com sucesso.")


if __name__ == "__main__":
    pipeline_cadastros_bronze()
