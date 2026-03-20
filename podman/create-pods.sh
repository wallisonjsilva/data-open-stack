#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NET_NAME="opendata-net"

ensure_network() {
  if ! podman network exists "${NET_NAME}"; then
    podman network create "${NET_NAME}"
  fi
}

ensure_volume() {
  local volume_name="$1"
  if ! podman volume exists "${volume_name}"; then
    podman volume create "${volume_name}" >/dev/null
  fi
}

ensure_pod() {
  local pod_name="$1"
  shift
  if ! podman pod exists "${pod_name}"; then
    podman pod create --name "${pod_name}" --network "${NET_NAME}" "$@"
  fi
}

run_if_missing() {
  local container_name="$1"
  shift
  if ! podman container exists "${container_name}"; then
    podman run -d "$@"
  fi
}

ensure_network
ensure_volume minio_data
ensure_volume redpanda_data
ensure_volume postgres_metastore_data
ensure_volume postgres_prefect_data

# Pod de Infraestrutura
ensure_pod opendata-infra \
  -p 9000:9000 \
  -p 9001:9001 \
  -p 9092:9092 \
  -p 9644:9644 \
  -p 8080:8080 \
  -p 8082:8082

run_if_missing minio \
  --pod opendata-infra \
  --name minio \
  --restart unless-stopped \
  -e MINIO_ROOT_USER=minioadmin \
  -e MINIO_ROOT_PASSWORD=minioadmin \
  -v minio_data:/data:Z \
  minio/minio:RELEASE.2026-01-28T01-17-07Z \
  server /data --console-address :9001

run_if_missing redpanda \
  --pod opendata-infra \
  --name redpanda \
  --restart unless-stopped \
  -v redpanda_data:/var/lib/redpanda/data:Z \
  docker.redpanda.com/redpandadata/redpanda:v25.1.2 \
  redpanda start \
  --overprovisioned \
  --smp 1 \
  --memory 1G \
  --reserve-memory 0M \
  --node-id 0 \
  --check=false \
  --kafka-addr PLAINTEXT://0.0.0.0:9092 \
  --advertise-kafka-addr PLAINTEXT://redpanda:9092 \
  --pandaproxy-addr 0.0.0.0:8082 \
  --advertise-pandaproxy-addr redpanda:8082 \
  --rpc-addr 0.0.0.0:33145 \
  --advertise-rpc-addr redpanda:33145

run_if_missing redpanda-console \
  --pod opendata-infra \
  --name redpanda-console \
  --restart unless-stopped \
  -e KAFKA_BROKERS=redpanda:9092 \
  -e REDPANDA_ADMINAPI_ENABLED=true \
  -e REDPANDA_ADMINAPI_URLS=http://redpanda:9644 \
  docker.redpanda.com/redpandadata/console:v2.8.7

if ! podman container exists minio-init; then
  podman run --rm --name minio-init --network "${NET_NAME}" \
    minio/mc:RELEASE.2026-02-15T09-33-08Z \
    /bin/sh -c "until /usr/bin/mc alias set local http://minio:9000 minioadmin minioadmin; do sleep 2; done; /usr/bin/mc mb -p local/bronze || true; /usr/bin/mc mb -p local/silver || true; /usr/bin/mc mb -p local/gold || true;"
fi

# Pod de Engine (lakehouse/query/processamento)
ensure_pod opendata-engine \
  -p 5432:5432 \
  -p 9083:9083 \
  -p 7077:7077 \
  -p 8081:8081 \
  -p 8083:8083 \
  -p 8085:8080

run_if_missing postgres-metastore \
  --pod opendata-engine \
  --name postgres-metastore \
  --restart unless-stopped \
  -e POSTGRES_USER=hive \
  -e POSTGRES_PASSWORD=hive \
  -e POSTGRES_DB=metastore \
  -v postgres_metastore_data:/var/lib/postgresql/data:Z \
  postgres:16

run_if_missing hive-metastore \
  --pod opendata-engine \
  --name hive-metastore \
  --restart unless-stopped \
  -e SERVICE_NAME=metastore \
  -e DB_DRIVER=postgres \
  -e SERVICE_OPTS="-Djavax.jdo.option.ConnectionDriverName=org.postgresql.Driver -Djavax.jdo.option.ConnectionURL=jdbc:postgresql://postgres-metastore:5432/metastore -Djavax.jdo.option.ConnectionUserName=hive -Djavax.jdo.option.ConnectionPassword=hive -Dhive.metastore.uris=thrift://hive-metastore:9083 -Dhive.metastore.warehouse.dir=s3a://silver/warehouse -Dfs.s3a.endpoint=http://minio:9000 -Dfs.s3a.access.key=minioadmin -Dfs.s3a.secret.key=minioadmin -Dfs.s3a.path.style.access=true" \
  -v "${ROOT_DIR}/hive/conf/hive-site.xml:/opt/hive/conf/hive-site.xml:ro,Z" \
  apache/hive:4.0.0

run_if_missing spark-master \
  --pod opendata-engine \
  --name spark-master \
  --restart unless-stopped \
  -e SPARK_MODE=master \
  -e SPARK_RPC_AUTHENTICATION_ENABLED=no \
  -e SPARK_RPC_ENCRYPTION_ENABLED=no \
  -e SPARK_LOCAL_STORAGE_ENCRYPTION_ENABLED=no \
  -e SPARK_SSL_ENABLED=no \
  -e AWS_ACCESS_KEY_ID=minioadmin \
  -e AWS_SECRET_ACCESS_KEY=minioadmin \
  -v "${ROOT_DIR}/spark/conf/spark-defaults.conf:/opt/bitnami/spark/conf/spark-defaults.conf:ro,Z" \
  bitnami/spark:3.5.2

run_if_missing spark-worker \
  --pod opendata-engine \
  --name spark-worker \
  --restart unless-stopped \
  -e SPARK_MODE=worker \
  -e SPARK_MASTER_URL=spark://spark-master:7077 \
  -e SPARK_WORKER_MEMORY=2G \
  -e SPARK_WORKER_CORES=2 \
  -e AWS_ACCESS_KEY_ID=minioadmin \
  -e AWS_SECRET_ACCESS_KEY=minioadmin \
  bitnami/spark:3.5.2

run_if_missing trino \
  --pod opendata-engine \
  --name trino \
  --restart unless-stopped \
  -v "${ROOT_DIR}/trino/etc:/etc/trino:ro,Z" \
  trinodb/trino:469

# Pod de Orquestração
ensure_pod opendata-orchestration -p 4200:4200

run_if_missing postgres-prefect \
  --pod opendata-orchestration \
  --name postgres-prefect \
  --restart unless-stopped \
  -e POSTGRES_USER=prefect \
  -e POSTGRES_PASSWORD=prefect \
  -e POSTGRES_DB=prefect \
  -v postgres_prefect_data:/var/lib/postgresql/data:Z \
  postgres:16

run_if_missing prefect-server \
  --pod opendata-orchestration \
  --name prefect-server \
  --restart unless-stopped \
  -e PREFECT_API_URL=http://prefect-server:4200/api \
  -e PREFECT_SERVER_API_HOST=0.0.0.0 \
  -e PREFECT_SERVER_DATABASE_CONNECTION_URL=postgresql+asyncpg://prefect:prefect@postgres-prefect:5432/prefect \
  prefecthq/prefect:2.20-python3.11 \
  prefect server start --host 0.0.0.0

run_if_missing dbt \
  --pod opendata-orchestration \
  --name dbt \
  --restart unless-stopped \
  -v "${ROOT_DIR}/dbt:/usr/app:Z" \
  -v "${ROOT_DIR}/dbt/profiles.yml:/root/.dbt/profiles.yml:ro,Z" \
  ghcr.io/dbt-labs/dbt-trino:1.8.latest \
  sleep infinity

# Pod de Apps Python
ensure_pod opendata-apps -p 8501:8501

run_if_missing ingestion-batch \
  --pod opendata-apps \
  --name ingestion-batch \
  --restart unless-stopped \
  -w /app \
  -v "${ROOT_DIR}/ingestion:/app:Z" \
  python:3.11-slim \
  /bin/sh -c "pip install --no-cache-dir -r requirements.txt && python batch_generator.py"

run_if_missing ingestion-stream-producer \
  --pod opendata-apps \
  --name ingestion-stream-producer \
  --restart unless-stopped \
  -w /app \
  -v "${ROOT_DIR}/ingestion:/app:Z" \
  python:3.11-slim \
  /bin/sh -c "pip install --no-cache-dir -r requirements.txt && python streaming_producer.py"

run_if_missing ingestion-stream-consumer \
  --pod opendata-apps \
  --name ingestion-stream-consumer \
  --restart unless-stopped \
  -w /app \
  -v "${ROOT_DIR}/ingestion:/app:Z" \
  python:3.11-slim \
  /bin/sh -c "pip install --no-cache-dir -r requirements.txt && python streaming_consumer_to_bronze.py"

run_if_missing streamlit \
  --pod opendata-apps \
  --name streamlit \
  --restart unless-stopped \
  -w /app \
  -v "${ROOT_DIR}/streamlit:/app:Z" \
  python:3.11-slim \
  /bin/sh -c "pip install --no-cache-dir -r requirements.txt && streamlit run app.py --server.port=8501 --server.address=0.0.0.0"

echo "Pods e containers criados/garantidos com sucesso."
podman pod ps
