import json
import os
import threading
import time

import boto3
from faker import Faker

DATA_FILE = os.path.join(os.path.dirname(__file__), "data.json")
BUCKET = "raw"
INTERVAL_CLIENTE = 60   # 1 minuto
INTERVAL_VENDEDOR = 120  # 2 minutos

fake = Faker("pt_BR")
lock = threading.Lock()

s3 = boto3.client(
    "s3",
    endpoint_url="http://minio:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin",
    region_name="us-east-1",
)


def load_db() -> dict:
    if os.path.exists(DATA_FILE):
        with open(DATA_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    return {"clientes": [], "vendedores": []}


def save_db(db: dict) -> None:
    with open(DATA_FILE, "w", encoding="utf-8") as f:
        json.dump(db, f, indent=2, ensure_ascii=False)


def upload_to_minio(entity: str, record: dict, id_field: str) -> None:
    try:
        key = f"batch/{entity}/{record[id_field]}.json"
        s3.put_object(
            Bucket=BUCKET,
            Key=key,
            Body=json.dumps(record, ensure_ascii=False).encode("utf-8"),
            ContentType="application/json",
        )
        print(f"[MINIO] {entity[:-1]} enviado → s3://{BUCKET}/{key}")
    except Exception as exc:
        print(f"[MINIO] Erro ao enviar {entity}: {exc}")


# ---------------------------------------------------------------------------
# Geradores
# ---------------------------------------------------------------------------

def generate_cliente() -> dict:
    return {
        "id_cliente": str(fake.uuid4()),
        "nome": fake.name(),
        "cpf": fake.cpf(),
        "email": fake.email(),
        "endereco": fake.address().replace("\n", ", "),
        "data_cadastro": fake.date_between(start_date="-2y", end_date="today").isoformat(),
    }


def generate_vendedor() -> dict:
    return {
        "id_vendedor": str(fake.uuid4()),
        "nome": fake.name(),
        "email": fake.email(),
        "regiao": fake.estado_sigla(),
        "data_contratacao": fake.date_between(start_date="-5y", end_date="today").isoformat(),
    }


# ---------------------------------------------------------------------------
# Loops das threads
# ---------------------------------------------------------------------------

def cliente_loop() -> None:
    while True:
        cliente = generate_cliente()
        with lock:
            db = load_db()
            db["clientes"].append(cliente)
            save_db(db)
        upload_to_minio("clientes", cliente, "id_cliente")
        print(
            f"[BATCH] +Cliente → {cliente['nome']} "
            f"({cliente['id_cliente'][:8]}...) "
            f"| total={len(load_db()['clientes'])}"
        )
        time.sleep(INTERVAL_CLIENTE)


def vendedor_loop() -> None:
    while True:
        vendedor = generate_vendedor()
        with lock:
            db = load_db()
            db["vendedores"].append(vendedor)
            save_db(db)
        upload_to_minio("vendedores", vendedor, "id_vendedor")
        print(
            f"[BATCH] +Vendedor → {vendedor['nome']} "
            f"({vendedor['id_vendedor'][:8]}...) "
            f"| total={len(load_db()['vendedores'])}"
        )
        time.sleep(INTERVAL_VENDEDOR)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    with lock:
        if not os.path.exists(DATA_FILE):
            save_db({"clientes": [], "vendedores": []})
            print(f"[INIT] {DATA_FILE} criado.")

    t_clientes = threading.Thread(target=cliente_loop, daemon=True, name="cliente-loop")
    t_vendedores = threading.Thread(target=vendedor_loop, daemon=True, name="vendedor-loop")

    t_clientes.start()
    t_vendedores.start()

    print("[BATCH] Iniciado — +1 cliente a cada 2 min | +1 vendedor a cada 5 min")
    print(f"[BATCH] Base local: {DATA_FILE}")

    t_clientes.join()
    t_vendedores.join()
