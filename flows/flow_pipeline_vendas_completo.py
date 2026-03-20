"""
Flow Prefect: pipeline_vendas_completo
-----------------------------------------
Orquestra o pipeline completo de vendas em três etapas sequenciais:

  1ª etapa — Ingestão streaming: consome vendas do Redpanda e grava no
             Iceberg bronze/silver (reusa o flow existente).
  2ª etapa — Curadoria silver:   gera dim_clientes, dim_vendedores e
             fato_vendas com transformações de negócio.
  3ª etapa — Gold big_table:     join entre dimensões e fato, gerando a
             tabela analítica final para consumo.

Cada etapa só dispara após a anterior concluir com sucesso.
"""

import subprocess

from prefect import flow, get_run_logger, task

from flow_ingest_vendas_streaming import pipeline_vendas_iceberg

# ---------------------------------------------------------------------------
# Configurações
# ---------------------------------------------------------------------------

SPARK_CONTAINER = "processing-spark"
CURATE_JOB_PATH = "/home/iceberg/notebooks/flows/jobs/curate_silver_job.py"
GOLD_JOB_PATH = "/home/iceberg/notebooks/flows/jobs/build_gold_job.py"


# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------


def _spark_submit(job_path: str, job_label: str, timeout: int = 900) -> None:
    """Helper para executar spark-submit no container Spark."""
    logger = get_run_logger()

    cmd = [
        "docker", "exec", SPARK_CONTAINER,
        "spark-submit",
        "--master", "local[*]",
        job_path,
    ]

    logger.info(f"[SPARK] Submetendo {job_label}")
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)

    if result.returncode != 0:
        logger.error(f"[SPARK] stderr:\n{result.stderr[-3000:]}")
        raise RuntimeError(
            f"spark-submit {job_label} falhou (rc={result.returncode}). Veja logs."
        )

    logger.info(f"[SPARK] {job_label} concluído:\n{result.stdout[-2000:]}")


@task(name="spark-submit-curate-silver", retries=3, retry_delay_seconds=120)
def submeter_curadoria_silver() -> None:
    """Executa spark-submit do job de curadoria no container Spark."""
    _spark_submit(CURATE_JOB_PATH, "curate_silver_job.py")


@task(name="spark-submit-build-gold", retries=3, retry_delay_seconds=120)
def submeter_build_gold() -> None:
    """Executa spark-submit do job gold big_table no container Spark."""
    _spark_submit(GOLD_JOB_PATH, "build_gold_job.py")


# ---------------------------------------------------------------------------
# Flow principal
# ---------------------------------------------------------------------------


@flow(
    name="pipeline-vendas-completo",
    description=(
        "Pipeline completo: 1) Ingestão streaming vendas → Iceberg, "
        "2) Curadoria silver (dim_clientes, dim_vendedores, fato_vendas), "
        "3) Gold big_table (join dimensões + fato)."
    ),
    retries=2,
    retry_delay_seconds=120,
)
def pipeline_vendas_completo() -> None:
    logger = get_run_logger()

    # ── Etapa 1: Ingestão streaming ──
    logger.info("[PIPELINE] Etapa 1 — Ingestão streaming vendas")
    pipeline_vendas_iceberg()

    # ── Etapa 2: Curadoria silver ──
    logger.info("[PIPELINE] Etapa 2 — Curadoria silver (dimensões + fato)")
    submeter_curadoria_silver()

    # ── Etapa 3: Gold big_table ──
    logger.info("[PIPELINE] Etapa 3 — Gold big_table")
    submeter_build_gold()

    logger.info("[PIPELINE] Pipeline completo finalizado com sucesso.")


if __name__ == "__main__":
    pipeline_vendas_completo()
