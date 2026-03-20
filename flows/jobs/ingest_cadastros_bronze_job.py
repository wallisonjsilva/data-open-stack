"""
PySpark Job: ingest_cadastros_bronze
--------------------------------------
Lê JSONs de clientes e vendedores do bucket `raw` (gerados pelo
batch_generator.py) e faz append nas tabelas Iceberg na camada bronze
**sem nenhum tratamento** — dado bruto, exatamente como chegou.

Origem (MinIO):
  s3a://raw/batch/clientes/dt=YYYY-MM-DD/hour=HH/{id}.json
  s3a://raw/batch/vendedores/dt=YYYY-MM-DD/hour=HH/{id}.json

Destino (Iceberg):
  lakehouse.bronze.clientes
  lakehouse.bronze.vendedores

Estratégias contra small files
--------------------------------
1. coalesce(1) antes do write — consolida micro-JSONs em 1 arquivo Parquet.
2. Propriedade da tabela `write.target-file-size-bytes = 128 MB`.
3. Compactação periódica via `rewrite_data_files` quando a partição
   acumula mais de COMPACTION_FILE_THRESHOLD arquivos.

Uso
----
spark-submit ingest_cadastros_bronze_job.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType
import boto3
from botocore.client import Config

# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------

CATALOG = "lakehouse"
DATABASE = "bronze"

RAW_BUCKET = "s3a://raw"

COMPACTION_FILE_THRESHOLD = 20

ENTITIES = {
    "clientes": {
        "raw_path": f"{RAW_BUCKET}/batch/clientes/",
        "table": f"{CATALOG}.{DATABASE}.clientes",
        "schema": StructType(
            [
                StructField("id_cliente", StringType(), nullable=False),
                StructField("nome", StringType(), nullable=True),
                StructField("cpf", StringType(), nullable=True),
                StructField("email", StringType(), nullable=True),
                StructField("endereco", StringType(), nullable=True),
                StructField("data_cadastro", StringType(), nullable=True),
            ]
        ),
        "partition_col": "dt_ingestao",
        "ddl_columns": """
            id_cliente      STRING  NOT NULL,
            nome            STRING,
            cpf             STRING,
            email           STRING,
            endereco        STRING,
            data_cadastro   STRING,
            dt_ingestao     DATE
        """,
    },
    "vendedores": {
        "raw_path": f"{RAW_BUCKET}/batch/vendedores/",
        "table": f"{CATALOG}.{DATABASE}.vendedores",
        "schema": StructType(
            [
                StructField("id_vendedor", StringType(), nullable=False),
                StructField("nome", StringType(), nullable=True),
                StructField("email", StringType(), nullable=True),
                StructField("regiao", StringType(), nullable=True),
                StructField("data_contratacao", StringType(), nullable=True),
            ]
        ),
        "partition_col": "dt_ingestao",
        "ddl_columns": """
            id_vendedor       STRING  NOT NULL,
            nome              STRING,
            email             STRING,
            regiao            STRING,
            data_contratacao  STRING,
            dt_ingestao       DATE
        """,
    },
}

ICEBERG_TABLE_PROPS = """
    'write.target-file-size-bytes'          = '134217728',
    'write.parquet.compression-codec'       = 'snappy',
    'write.metadata.metrics.default'        = 'truncate(16)',
    'history.expire.max-snapshot-age-ms'    = '604800000'
"""

MINIO_ENDPOINT = "http://minio:9000"
MINIO_KEY = "minioadmin"
MINIO_SECRET = "minioadmin"


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_KEY,
        aws_secret_access_key=MINIO_SECRET,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def _parse_s3a(path: str) -> tuple:
    """Converte 's3a://bucket/prefix/' → ('bucket', 'prefix/')."""
    without_scheme = path.replace("s3a://", "")
    bucket, _, prefix = without_scheme.partition("/")
    return bucket, prefix


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("ingest-cadastros-bronze")
        .getOrCreate()
    )


def ensure_table_exists(spark: SparkSession, cfg: dict) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG}.{DATABASE}")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {cfg['table']} (
            {cfg['ddl_columns']}
        )
        USING iceberg
        PARTITIONED BY ({cfg['partition_col']})
        TBLPROPERTIES ({ICEBERG_TABLE_PROPS})
        """
    )


def compact_if_needed(spark: SparkSession, table: str, partition_col: str, partition_val: str) -> None:
    try:
        count_df = spark.sql(
            f"""
            SELECT COUNT(*) AS qtd
            FROM {table}.files
            WHERE partition.{partition_col} = DATE('{partition_val}')
            """
        )
        file_count = count_df.collect()[0]["qtd"]
    except Exception:
        return

    if file_count >= COMPACTION_FILE_THRESHOLD:
        print(
            f"[COMPACTION] {file_count} arquivos na partição "
            f"{partition_col}={partition_val} de {table}. Compactando..."
        )
        spark.sql(
            f"""
            CALL {CATALOG}.system.rewrite_data_files(
                table => '{DATABASE}.{table.split('.')[-1]}',
                where => '{partition_col} = DATE("{partition_val}")',
                options => map(
                    'target-file-size-bytes', '134217728',
                    'max-concurrent-file-group-rewrites', '4'
                )
            )
            """
        )
        print(f"[COMPACTION] Concluída para {table} / {partition_val}.")
    else:
        print(
            f"[COMPACTION] {file_count} arquivo(s) em {table} / {partition_val} "
            f"— abaixo do limiar ({COMPACTION_FILE_THRESHOLD})."
        )


def list_raw_files(spark: SparkSession, base_path: str) -> bool:
    """Verifica via boto3 se existem objetos no prefixo S3 (sem depender de S3AFileSystem)."""
    bucket, prefix = _parse_s3a(base_path)
    try:
        s3 = _s3_client()
        resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
        return resp.get("KeyCount", 0) > 0
    except Exception as exc:
        print(f"[LIST] Erro ao listar {base_path}: {exc}")
        return False


def move_to_processed(spark: SparkSession, base_path: str, entity_name: str) -> None:
    """Move objetos de raw/batch/{entity}/ para raw/processed/{entity}/ via boto3."""
    bucket, prefix = _parse_s3a(base_path)
    s3 = _s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    count = 0
    try:
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                src_key = obj["Key"]
                filename = src_key.split("/")[-1]
                dst_key = f"processed/{entity_name}/{filename}"
                s3.copy_object(
                    Bucket=bucket,
                    CopySource={"Bucket": bucket, "Key": src_key},
                    Key=dst_key,
                )
                s3.delete_object(Bucket=bucket, Key=src_key)
                count += 1
        print(f"[MOVE] {count} arquivos movidos de {base_path} → s3a://{bucket}/processed/{entity_name}/")
    except Exception as exc:
        print(f"[MOVE] Aviso ao mover arquivos de {base_path}: {exc}")


# ---------------------------------------------------------------------------
# Ingestão de uma entidade
# ---------------------------------------------------------------------------


def ingest_entity(spark: SparkSession, entity_name: str, cfg: dict) -> None:
    raw_path = cfg["raw_path"]

    # Verifica se a pasta raiz existe antes de tentar ler
    if not list_raw_files(spark, raw_path):
        print(f"[{entity_name.upper()}] Sem arquivos novos em {raw_path}. Pulando.")
        return

    print(f"[{entity_name.upper()}] Lendo JSONs de forma recursiva em {raw_path}")

    # A mágica está nestas duas opções:
    raw_df = (
        spark.read
        .format("json")
        .option("recursiveFileLookup", "true") # <--- Habilita busca em todas as subpastas
        .option("mode", "PERMISSIVE")
        .schema(cfg["schema"])
        .load(raw_path) # <--- Aponta apenas para a raiz: s3a://raw/batch/clientes/
    )

    record_count = raw_df.count()

    if record_count == 0:
        print(f"[{entity_name.upper()}] Nenhum registro válido encontrado. Pulando.")
        return

    print(f"[{entity_name.upper()}] {record_count} registros lidos.")

    # Coluna de partição — data de ingestão (sem tratamento nos dados)
    df = raw_df.withColumn("dt_ingestao", F.current_date())

    ensure_table_exists(spark, cfg)

    # coalesce(1) para evitar small files no append
    df_write = df.coalesce(1)

    df_write.writeTo(cfg["table"]).option("mergeSchema", "true").append()

    print(f"[{entity_name.upper()}] {record_count} registros gravados em {cfg['table']} (append).")

    # Compactação condicional
    today = str(df.select(F.col("dt_ingestao")).first()[0])
    compact_if_needed(spark, cfg["table"], cfg["partition_col"], today)

    # Move JSONs processados para raw/processed/{entity}/
    move_to_processed(spark, raw_path, entity_name)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def main() -> None:
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("[JOB] Iniciando ingestão de cadastros raw → bronze (Iceberg)")

    for entity_name, cfg in ENTITIES.items():
        try:
            ingest_entity(spark, entity_name, cfg)
        except Exception as exc:
            print(f"[{entity_name.upper()}] ERRO: {exc}")

    spark.stop()
    print("[JOB] Concluído.")


if __name__ == "__main__":
    main()
