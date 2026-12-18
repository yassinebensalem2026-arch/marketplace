"""Simulateur de trafic : des clients fictifs passent des commandes via la PASSERELLE (comme une vraie appli) et génèrent un flux de clics Kafka.
Environ 2 % des clics sont volontairement invalides, pour que les contrôles qualité du lac aient quelque chose à attraper."""
import json
import logging
import os
import random
import threading
import time
import uuid
from datetime import datetime, timezone

import httpx
from confluent_kafka import Producer

logging.basicConfig(level=logging.INFO, format='{"ts":"%(asctime)s","service":"simulator","msg":"%(message)s"}')
log = logging.getLogger("sim")
GW = os.environ.get("GATEWAY_URL", "http://gateway")
SECRET = os.environ["SVC_SIMULATOR_SECRET"]
ORDERS_PER_MIN = float(os.environ.get("SIM_ORDERS_PER_MIN", "12"))
PRODUCTS, CUSTOMERS = list(range(1, 13)), 200
PAUSED = threading.Event()


def event(event_type: str, payload: dict) -> bytes:
    return json.dumps({"event_id": str(uuid.uuid4()), "event_type": event_type, "event_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                       "producer": "simulator", "schema_version": 1, "payload": payload}).encode()


class Token:
    def __init__(self, client):
        self.client, self.value, self.exp = client, None, 0.0

    def get(self) -> str:
        if not self.value or time.time() > self.exp - 30:
            r = self.client.post(f"{GW}/v1/auth/service-token", json={"client_id": "svc:simulator", "client_secret": SECRET})
            r.raise_for_status()
            body = r.json()
            self.value, self.exp = body["access_token"], time.time() + body["expires_in"]
        return self.value


def wait_ready(client: httpx.Client) -> None:
    while True:
        try:
            if client.post(f"{GW}/v1/auth/service-token", json={"client_id": "svc:simulator", "client_secret": SECRET}).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        log.info("attente de la plateforme")
        time.sleep(3)


def orders_loop(client: httpx.Client, token: Token) -> None:
    while True:
        time.sleep(random.expovariate(ORDERS_PER_MIN / 60.0))
        if PAUSED.is_set():
            continue
        lines = [{"product_id": p, "quantity": random.choice([1, 1, 1, 2, 3])} for p in random.sample(PRODUCTS, random.choice([1, 1, 2, 3]))]
        body = {"customer_id": random.randint(1, CUSTOMERS), "lines": lines}
        try:
            r = client.post(f"{GW}/v1/orders", json=body, headers={"Authorization": f"Bearer {token.get()}", "Idempotency-Key": str(uuid.uuid4())}, timeout=20)
            log.info("commande %s -> %s", r.status_code, (r.json().get("status") or r.json().get("code")) if r.headers.get("content-type", "").startswith("application/json") else "")
        except Exception as exc:       # noqa: BLE001
            log.warning("commande échouée: %s", exc)


def clicks_loop(producer: Producer) -> None:
    sessions = [f"s{random.randint(1000, 9999)}" for _ in range(40)]
    while True:
        time.sleep(0.4)
        if PAUSED.is_set():
            continue
        r, session = random.random(), random.choice(sessions)
        user = f"u{sessions.index(session) + 1}"
        if r < 0.007:
            payload, kind = {"user_id": None, "session_id": session, "page": "/"}, "page_view"            # invalide : visiteur inconnu
        elif r < 0.014:
            payload, kind = {"user_id": user, "session_id": session}, "teleport"                         # invalide : type inconnu
        elif r < 0.02:
            payload, kind = {"user_id": "", "session_id": session, "page": "/"}, "page_view"             # invalide : user vide
        elif r < 0.30:
            payload, kind = {"user_id": user, "session_id": session, "product_id": random.choice(PRODUCTS)}, "add_to_cart"
        else:
            payload, kind = {"user_id": user, "session_id": session, "page": random.choice(["/", "/catalogue", "/panier", f"/produit/{random.choice(PRODUCTS)}"]),
                             "product_id": random.choice(PRODUCTS + [None])}, "page_view"
        producer.produce("market.clickstream", key=session.encode(), value=event(kind, payload))
        producer.poll(0)


def main() -> None:
    client = httpx.Client()
    wait_ready(client)
    producer = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"), "enable.idempotence": True, "linger.ms": 50})
    token = Token(client)
    threading.Thread(target=clicks_loop, args=(producer,), daemon=True).start()
    log.info("simulateur démarré : %.0f commandes/min", ORDERS_PER_MIN)
    orders_loop(client, token)


if __name__ == "__main__":
    main()
