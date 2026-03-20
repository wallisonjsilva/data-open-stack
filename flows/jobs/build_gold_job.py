"""
PySpark Job: build_gold
-------------------------
Lê as tabelas silver curadas (dim_clientes, dim_vendedores, fato_vendas)
e gera a big_table na camada gold com join entre fato e dimensões.

Resultado — lakehouse.gold.big_table:
  - nome_cliente   (da dim_clientes)
  - nome_vendedor  (da dim_vendedores)
  - data_venda     (formato dd/MM/yyyy da fato_vendas)
  - produto        (UPPER, da fato_vendas)
  - valor          (R$ formatado, da fato_vendas)

Small files: coalesce(1) + compactação periódica.

Uso
----
spark-submit build_gold_job.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------

CATALOG = "lakehouse"
SILVER = "silver"
GOLD = "gold"

DIM_CLIENTES = f"{CATALOG}.{SILVER}.dim_clientes"
DIM_VENDEDORES = f"{CATALOG}.{SILVER}.dim_vendedores"
FATO_VENDAS = f"{CATALOG}.{SILVER}.fato_vendas"
BIG_TABLE = f"{CATALOG}.{GOLD}.big_table"

COMPACTION_FILE_THRESHOLD = 20

ICEBERG_TABLE_PROPS = """
    'write.target-file-size-bytes'          = '134217728',
    'write.parquet.compression-codec'       = 'snappy',
    'write.metadata.metrics.default'        = 'truncate(16)',
    'history.expire.max-snapshot-age-ms'    = '604800000'
"""


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("build-gold-big-table")
        .getOrCreate()
    )


def compact_if_needed(spark: SparkSession, full_table: str, partition_col: str, partition_val: str) -> None:
    try:
        count_df = spark.sql(
            f"""
            SELECT COUNT(*) AS qtd
            FROM {full_table}.files
            WHERE partition.{partition_col} = DATE('{partition_val}')
            """
        )
        file_count = count_df.collect()[0]["qtd"]
    except Exception:
        return

    db_table = ".".join(full_table.split(".")[-2:])
    if file_count >= COMPACTION_FILE_THRESHOLD:
        print(f"[COMPACTION] {file_count} arquivos em {full_table}/{partition_val}. Compactando...")
        spark.sql(
            f"""
            CALL {CATALOG}.system.rewrite_data_files(
                table => '{db_table}',
                where => '{partition_col} = DATE("{partition_val}")',
                options => map(
                    'target-file-size-bytes', '134217728',
                    'max-concurrent-file-group-rewrites', '4'
                )
            )
            """
        )
        print(f"[COMPACTION] Concluída para {full_table}/{partition_val}.")
    else:
        print(f"[COMPACTION] {file_count} arquivo(s) em {full_table}/{partition_val} — OK.")


# ---------------------------------------------------------------------------
# Build big_table
# ---------------------------------------------------------------------------


def build_big_table(spark: SparkSession) -> None:
    print(f"[GOLD] Lendo dimensões e fato do silver...")

    fato = spark.table(FATO_VENDAS)
    clientes = spark.table(DIM_CLIENTES)
    vendedores = spark.table(DIM_VENDEDORES)

    if fato.head(1) is None or len(fato.head(1)) == 0:
        print("[GOLD] fato_vendas vazia. Nada a gerar.")
        return

    big = (
        fato
        .join(clientes, fato.id_cliente == clientes.id_cliente, "left")
        .join(vendedores, fato.id_vendedor == vendedores.id_vendedor, "left")
        .select(
            clientes.nome.alias("nome_cliente"),
            vendedores.nome.alias("nome_vendedor"),
            fato.data_venda_fmt.alias("data_venda"),
            fato.produto,
            fato.valor_formatado.alias("valor"),
        )
        .withColumn("dt_processamento", F.current_date())
    )

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG}.{GOLD}")

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {BIG_TABLE} (
            nome_cliente      STRING,
            nome_vendedor     STRING,
            data_venda        STRING,
            produto           STRING,
            valor             STRING,
            dt_processamento  DATE
        )
        USING iceberg
        PARTITIONED BY (dt_processamento)
        TBLPROPERTIES ({ICEBERG_TABLE_PROPS})
        """
    )

    big.coalesce(1).writeTo(BIG_TABLE).option("mergeSchema", "true").append()

    row_count = big.count()
    print(f"[GOLD] {row_count} registros gravados em {BIG_TABLE}.")

    today = str(big.select("dt_processamento").first()[0])
    compact_if_needed(spark, BIG_TABLE, "dt_processamento", today)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def main() -> None:
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("[JOB] Iniciando build da camada gold — big_table")
    build_big_table(spark)
    spark.stop()
    print("[JOB] Gold big_table concluída.")


if __name__ == "__main__":
    main()
