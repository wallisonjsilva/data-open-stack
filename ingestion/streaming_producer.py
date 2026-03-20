import json
import os
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer
from faker import Faker

TOPIC = "transactions_stream"
DATA_FILE = os.path.join(os.path.dirname(__file__), "data.json")
INTERVAL_MIN = 29    # segundos mínimos entre vendas
INTERVAL_MAX = 30   # segundos máximos entre vendas

PRODUTOS = [
    "Notebook", "Smartphone", "Tablet", "Monitor", "Teclado", "Mouse",
    "Fone de Ouvido", "Webcam", "HD Externo", "SSD", "Impressora", "Roteador",
    "Câmera", "Projetor", "Smart TV", "Caixa de Som", "Carregador", "Pen Drive",
]

fake = Faker("pt_BR")
producer = Producer({"bootstrap.servers": "redpanda:9092"})


def load_db() -> dict:
    if os.path.exists(DATA_FILE):
        with open(DATA_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    return {"clientes": [], "vendedores": []}


def build_event(db: dict) -> dict:
    cliente = random.choice(db["clientes"])
    vendedor = random.choice(db["vendedores"])
    return {
        "id_venda": str(fake.uuid4()),
        "id_cliente": cliente["id_cliente"],
        "id_vendedor": vendedor["id_vendedor"],
        "produto": random.choice(PRODUTOS),
        "valor": round(random.uniform(49.90, 4999.90), 2),
        "data": datetime.now(timezone.utc).isoformat(),
    }


if __name__ == "__main__":
    print("[STREAM] Aguardando base mínima de clientes e vendedores...")
    while True:
        db = load_db()

        if db["clientes"] and db["vendedores"]:
            event = build_event(db)
            producer.produce(TOPIC, json.dumps(event).encode("utf-8"))
            producer.flush(2)
            print(
                f"[STREAM] Venda enviada → "
                f"Cliente {event['id_cliente'][:8]}... | "
                f"Vendedor {event['id_vendedor'][:8]}... | "
                f"{event['produto']} | R$ {event['valor']:.2f}"
            )
        else:
            print(
                f"[STREAM] Base incompleta "
                f"(clientes={len(db['clientes'])}, vendedores={len(db['vendedores'])}). "
                "Aguardando..."
            )

        time.sleep(random.uniform(INTERVAL_MIN, INTERVAL_MAX))
