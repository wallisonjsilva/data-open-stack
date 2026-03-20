"""
PySpark Job: ingest_vendas_iceberg
------------------------------------
Lê um micro-batch de vendas (NDJSON) do staging no MinIO e faz append
na tabela Iceberg `lakehouse.silver.vendas`.

Estratégias contra small files
--------------------------------
1. coalesce(1) antes do write — garante 1 arquivo por micro-batch.
2. Propriedade da tabela `write.target-file-size-bytes = 128 MB`.
3. Compactação periódica via `RewriteDataFiles` quando o número de
   arquivos na partição exceder `COMPACTION_FILE_THRESHOLD`.

Uso
----
spark-submit ingest_vendas_iceberg_job.py --staging-path s3a://raw/staging/vendas/...
"""

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------

CATALOG = "lakehouse"
DATABASE = "silver"
TABLE = "vendas"
FULL_TABLE = f"{CATALOG}.{DATABASE}.{TABLE}"

# Limiar de small files por partição para acionar compactação automática
COMPACTION_FILE_THRESHOLD = 20

# Schema do evento gerado pelo streaming_producer.py
VENDA_SCHEMA = StructType(
    [
        StructField("id_venda", StringType(), nullable=False),
        StructField("id_cliente", StringType(), nullable=False),
        StructField("id_vendedor", StringType(), nullable=False),
        StructField("produto", StringType(), nullable=True),
        StructField("valor", DoubleType(), nullable=True),
        StructField("data", StringType(), nullable=True),  # ISO-8601 string
    ]
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("ingest-vendas-iceberg")
        # As configurações abaixo são herdadas do spark-defaults.conf
        # quando executado via spark-submit no container.
        .getOrCreate()
    )


def ensure_table_exists(spark: SparkSession) -> None:
    """Cria a tabela Iceberg se não existir, com propriedades otimizadas."""
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG}.{DATABASE}")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {FULL_TABLE} (
            id_venda     STRING     NOT NULL,
            id_cliente   STRING     NOT NULL,
            id_vendedor  STRING     NOT NULL,
            produto      STRING,
            valor        DOUBLE,
            data         TIMESTAMP,
            data_venda   DATE
        )
        USING iceberg
        PARTITIONED BY (data_venda)
        TBLPROPERTIES (
            'write.target-file-size-bytes'   = '134217728',
            'write.parquet.compression-codec' = 'snappy',
            'write.metadata.metrics.default'  = 'truncate(16)',
            'history.expire.max-snapshot-age-ms' = '604800000'
        )
        """
    )


def compact_partition_if_needed(spark: SparkSession, partition_date: str) -> None:
    """
    Executa RewriteDataFiles na partição do dia atual se houver muitos
    small files acumulados.
    """
    count_df = spark.sql(
        f"""
        SELECT COUNT(*) AS qtd
        FROM {CATALOG}.{DATABASE}.{TABLE}.files
        WHERE partition.data_venda = DATE('{partition_date}')
        """
    )
    file_count = count_df.collect()[0]["qtd"]

    if file_count >= COMPACTION_FILE_THRESHOLD:
        print(
            f"[COMPACTION] {file_count} arquivos na partição {partition_date} "
            f"(limiar={COMPACTION_FILE_THRESHOLD}). Iniciando RewriteDataFiles..."
        )
        from pyspark.sql import DataFrameWriter  # noqa: F401 – apenas para garantir import

        # Usa a SparkAction do Iceberg para compactação
        from org.apache.iceberg.actions import RewriteDataFiles  # type: ignore  # noqa: F401

        table = spark._jvm.org.apache.iceberg.catalog.CatalogUtil.loadCatalog(  # type: ignore
            spark._jsparkSession.sessionState().catalogManager().currentCatalog()
            .name(),
            {},
            spark._jvm.org.apache.hadoop.conf.Configuration(),
        )

        # Alternativa via SQL (disponível no Iceberg Spark Extensions >= 1.2)
        spark.sql(
            f"""
            CALL {CATALOG}.system.rewrite_data_files(
                table => '{DATABASE}.{TABLE}',
                where => 'data_venda = DATE("{partition_date}")',
                options => map(
                    'target-file-size-bytes', '134217728',
                    'max-concurrent-file-group-rewrites', '4'
                )
            )
            """
        )
        print(f"[COMPACTION] Compactação concluída para {partition_date}.")
    else:
        print(
            f"[COMPACTION] {file_count} arquivo(s) na partição {partition_date}. "
            "Abaixo do limiar — sem compactação."
        )


def delete_staging(spark: SparkSession, staging_path: str) -> None:
    """Remove o arquivo de staging do MinIO após ingestão bem-sucedida."""
    try:
        hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(staging_path)  # type: ignore
        fs = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())  # type: ignore
        fs.delete(hadoop_path, False)
        print(f"[STAGING] Arquivo removido: {staging_path}")
    except Exception as exc:
        # Não falha o job por erro de limpeza
        print(f"[STAGING] Aviso: não foi possível remover {staging_path}: {exc}")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def main(staging_path: str) -> None:
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print(f"[JOB] Iniciando leitura de: {staging_path}")

    # 1. Lê o NDJSON do staging com schema explícito
    raw_df = (
        spark.read.schema(VENDA_SCHEMA)
        .option("mode", "DROPMALFORMED")
        .json(staging_path)
    )

    record_count = raw_df.count()
    if record_count == 0:
        print("[JOB] Staging vazio — nada a ingerir.")
        delete_staging(spark, staging_path)
        spark.stop()
        return

    print(f"[JOB] {record_count} registros lidos do staging.")

    # 2. Parse e enriquecimento de colunas
    df = raw_df.withColumn(
        "data",
        F.to_timestamp("data"),         # string ISO-8601 → Timestamp
    ).withColumn(
        "data_venda",
        F.to_date("data"),              # coluna de partição
    ).filter(
        F.col("id_venda").isNotNull()   # descarta registros inválidos
    )

    # 3. Garante que a tabela Iceberg existe
    ensure_table_exists(spark)

    # 4. Coalesce para 1 arquivo → evita small files em micro-batches
    #    (write.target-file-size-bytes descarta os que ultrapassam 128 MB)
    df_write = df.coalesce(1)

    # 5. Append na tabela Iceberg
    (
        df_write.writeTo(FULL_TABLE)
        .option("mergeSchema", "true")
        .append()
    )
    print(f"[JOB] {record_count} registros gravados em {FULL_TABLE} (append).")

    # 6. Compactação condicional da partição do dia
    today = df.agg(F.max("data_venda")).collect()[0][0]
    if today:
        compact_partition_if_needed(spark, str(today))

    # 7. Remove staging
    delete_staging(spark, staging_path)

    spark.stop()
    print("[JOB] Concluído.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest vendas → Iceberg")
    parser.add_argument(
        "--staging-path",
        required=True,
        help="Caminho s3a:// do arquivo NDJSON de staging.",
    )
    args = parser.parse_args()
    main(args.staging_path)
