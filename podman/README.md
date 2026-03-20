# Podman (baseado no docker-compose.yaml)

O arquivo `docker-compose.yaml` foi copiado de `docker-compose-original.yml` e é a referência única da stack.

## Subir com Podman Compose

```bash
cd /mnt/games/projetos/openstack-data-engineer
podman compose -f docker-compose.yaml up -d
podman compose -f docker-compose.yaml ps
```

## Arquitetura em Pods (manual)

Para organizar por domínios, use:

- `podman/create-pods.sh`

Pods criados:
- `opendata-infra`: MinIO, Redpanda, Redpanda Console
- `opendata-engine`: Hive, Spark, Trino, Postgres Metastore
- `opendata-orchestration`: Prefect, dbt, Postgres Prefect
- `opendata-apps`: Ingestion batch/stream e Streamlit

> O script usa os mesmos componentes definidos no compose de referência.
