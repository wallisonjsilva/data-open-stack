"""
PySpark Job: curate_silver
----------------------------
Lê as tabelas bronze (clientes, vendedores, vendas) e gera as tabelas
curadas na camada silver:

  lakehouse.silver.dim_clientes
  lakehouse.silver.dim_vendedores
  lakehouse.silver.fato_vendas

Transformações aplicadas
--------------------------
dim_clientes:
  - data_cadastro  → formato dd/MM/yyyy
  - cpf            → removido; substituído por cpf_hash (SHA-256)
  - nome           → UPPER

dim_vendedores:
  - data_contratacao → formato dd/MM/yyyy
  - nome             → UPPER
  - email            → UPPER

fato_vendas:
  - valor    → string com prefixo "R$ " e 2 casas decimais
  - data     → formato dd/MM/yyyy
  - produto  → UPPER
  - FK id_cliente, id_vendedor mantidos para join com dimensões

Estratégia contra small files: coalesce(1) + compactação periódica.

Uso
----
spark-submit curate_silver_job.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------

CATALOG = "lakehouse"
BRONZE = "bronze"
SILVER = "silver"

COMPACTION_FILE_THRESHOLD = 20

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("curate-silver")
        .getOrCreate()
    )


def ensure_database(spark: SparkSession, db: str) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG}.{db}")


ICEBERG_TABLE_PROPS = """
    'write.target-file-size-bytes'          = '134217728',
    'write.parquet.compression-codec'       = 'snappy',
    'write.metadata.metrics.default'        = 'truncate(16)',
    'history.expire.max-snapshot-age-ms'    = '604800000'
"""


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
# Curadoria: dim_clientes
# ---------------------------------------------------------------------------


def curate_dim_clientes(spark: SparkSession) -> None:
    bronze_table = f"{CATALOG}.{BRONZE}.clientes"
    silver_table = f"{CATALOG}.{SILVER}.dim_clientes"

    print(f"[DIM_CLIENTES] Lendo {bronze_table}")
    df = spark.table(bronze_table)

    if df.head(1) is None or len(df.head(1)) == 0:
        print("[DIM_CLIENTES] Tabela bronze vazia. Pulando.")
        return

    curated = (
        df
        .withColumn("nome", F.upper(F.col("nome")))
        .withColumn(
            "data_cadastro",
            F.date_format(F.to_date(F.col("data_cadastro"), "yyyy-MM-dd"), "dd/MM/yyyy"),
        )
        .withColumn("cpf_hash", F.sha2(F.col("cpf"), 256))
        .drop("cpf")
        .withColumn("dt_curadoria", F.current_date())
        .select(
            "id_cliente",
            "nome",
            "cpf_hash",
            "email",
            "endereco",
            "data_cadastro",
            "dt_ingestao",
            "dt_curadoria",
        )
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {silver_table} (
            id_cliente      STRING  NOT NULL,
            nome            STRING,
            cpf_hash        STRING,
            email           STRING,
            endereco        STRING,
            data_cadastro   STRING,
            dt_ingestao     DATE,
            dt_curadoria    DATE
        )
        USING iceberg
        PARTITIONED BY (dt_curadoria)
        TBLPROPERTIES ({ICEBERG_TABLE_PROPS})
        """
    )

    curated.coalesce(1).writeTo(silver_table).option("mergeSchema", "true").append()

    row_count = curated.count()
    print(f"[DIM_CLIENTES] {row_count} registros gravados em {silver_table}.")

    today = str(curated.select("dt_curadoria").first()[0])
    compact_if_needed(spark, silver_table, "dt_curadoria", today)


# ---------------------------------------------------------------------------
# Curadoria: dim_vendedores
# ---------------------------------------------------------------------------


def curate_dim_vendedores(spark: SparkSession) -> None:
    bronze_table = f"{CATALOG}.{BRONZE}.vendedores"
    silver_table = f"{CATALOG}.{SILVER}.dim_vendedores"

    print(f"[DIM_VENDEDORES] Lendo {bronze_table}")
    df = spark.table(bronze_table)

    if df.head(1) is None or len(df.head(1)) == 0:
        print("[DIM_VENDEDORES] Tabela bronze vazia. Pulando.")
        return

    curated = (
        df
        .withColumn("nome", F.upper(F.col("nome")))
        .withColumn("email", F.upper(F.col("email")))
        .withColumn(
            "data_contratacao",
            F.date_format(F.to_date(F.col("data_contratacao"), "yyyy-MM-dd"), "dd/MM/yyyy"),
        )
        .withColumn("dt_curadoria", F.current_date())
        .select(
            "id_vendedor",
            "nome",
            "email",
            "regiao",
            "data_contratacao",
            "dt_ingestao",
            "dt_curadoria",
        )
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {silver_table} (
            id_vendedor       STRING  NOT NULL,
            nome              STRING,
            email             STRING,
            regiao            STRING,
            data_contratacao  STRING,
            dt_ingestao       DATE,
            dt_curadoria      DATE
        )
        USING iceberg
        PARTITIONED BY (dt_curadoria)
        TBLPROPERTIES ({ICEBERG_TABLE_PROPS})
        """
    )

    curated.coalesce(1).writeTo(silver_table).option("mergeSchema", "true").append()

    row_count = curated.count()
    print(f"[DIM_VENDEDORES] {row_count} registros gravados em {silver_table}.")

    today = str(curated.select("dt_curadoria").first()[0])
    compact_if_needed(spark, silver_table, "dt_curadoria", today)


# ---------------------------------------------------------------------------
# Curadoria: fato_vendas
# ---------------------------------------------------------------------------


def curate_fato_vendas(spark: SparkSession) -> None:
    bronze_table = f"{CATALOG}.{SILVER}.vendas"  # vendas já está no silver pelo streaming
    silver_table = f"{CATALOG}.{SILVER}.fato_vendas"

    print(f"[FATO_VENDAS] Lendo {bronze_table}")
    df = spark.table(bronze_table)

    if df.head(1) is None or len(df.head(1)) == 0:
        print("[FATO_VENDAS] Tabela bronze vazia. Pulando.")
        return

    curated = (
        df
        .withColumn("produto", F.upper(F.col("produto")))
        .withColumn(
            "valor_formatado",
            F.concat(F.lit("R$ "), F.format_number(F.col("valor"), 2)),
        )
        .withColumn(
            "data_venda_fmt",
            F.date_format(F.col("data"), "dd/MM/yyyy"),
        )
        .withColumn("dt_curadoria", F.current_date())
        .select(
            "id_venda",
            "id_cliente",
            "id_vendedor",
            "produto",
            "valor",
            "valor_formatado",
            "data",
            "data_venda_fmt",
            "data_venda",
            "dt_curadoria",
        )
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {silver_table} (
            id_venda          STRING  NOT NULL,
            id_cliente        STRING  NOT NULL,
            id_vendedor       STRING  NOT NULL,
            produto           STRING,
            valor             DOUBLE,
            valor_formatado   STRING,
            data              TIMESTAMP,
            data_venda_fmt    STRING,
            data_venda        DATE,
            dt_curadoria      DATE
        )
        USING iceberg
        PARTITIONED BY (dt_curadoria)
        TBLPROPERTIES ({ICEBERG_TABLE_PROPS})
        """
    )

    curated.coalesce(1).writeTo(silver_table).option("mergeSchema", "true").append()

    row_count = curated.count()
    print(f"[FATO_VENDAS] {row_count} registros gravados em {silver_table}.")

    today = str(curated.select("dt_curadoria").first()[0])
    compact_if_needed(spark, silver_table, "dt_curadoria", today)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def main() -> None:
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    ensure_database(spark, SILVER)

    print("[JOB] Iniciando curadoria bronze/silver → silver (dimensões + fato)")

    curate_dim_clientes(spark)
    curate_dim_vendedores(spark)
    curate_fato_vendas(spark)

    spark.stop()
    print("[JOB] Curadoria concluída.")


if __name__ == "__main__":
    main()
