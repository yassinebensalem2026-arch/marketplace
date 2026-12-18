"""Outbox transactionnelle : l'événement est écrit dans la même transaction SQL que la donnée métier,
puis publié sur Kafka par un relais asynchrone. Aucune perte si Kafka est indisponible (at-least-once ;
les consommateurs dédupliquent sur event_id)."""
import asyncio
import json
import logging

import time

from prometheus_client import Counter, Gauge, Histogram
from psycopg.types.json import Jsonb

from .events import make_event

log = logging.getLogger("outbox")
PUBLISHED = Counter("outbox_published_total", "Événements publiés sur Kafka", ["service", "topic"])
PRODUCER_ERRORS = Counter("kafka_producer_errors_total", "Messages Kafka non acquittés par le broker", ["client"])
PRODUCER_SEND_SECONDS = Histogram("kafka_producer_send_seconds", "Durée d'envoi + acquittement d'un lot Kafka", ["client"], buckets=(.01, .025, .05, .1, .25, .5, 1, 2.5, 5, 15))
PRODUCER_BATCH = Histogram("kafka_producer_batch_messages", "Taille des lots envoyés", ["client"], buckets=(1, 2, 5, 10, 25, 50, 100, 200))
RELAY_FAILURES = Counter("outbox_relay_failures_total", "Échecs du relais outbox (Kafka indisponible…)", ["service"])
PENDING = Gauge("outbox_pending_events", "Événements en attente de publication", ["service"])


async def enqueue(conn, schema: str, topic: str, key: str, event_type: str, payload: dict, producer: str) -> dict:
    """À appeler DANS la transaction métier."""
    event = make_event(event_type, payload, producer)
    await conn.execute(f"INSERT INTO {schema}.outbox (topic, key, payload) VALUES (%s, %s, %s)", (topic, key, Jsonb(event)))
    return event


class KafkaSender:
    """Producteur idempotent (acks=all). `send` ne rend la main qu'une fois tous les messages acquittés."""

    def __init__(self, bootstrap_servers: str, client_id: str):
        from confluent_kafka import Producer
        self.client_id = client_id
        self._producer = Producer({
            "bootstrap.servers": bootstrap_servers, "client.id": client_id,
            "enable.idempotence": True, "acks": "all", "linger.ms": 5, "message.timeout.ms": 15000,
        })

    async def send(self, messages: list[tuple[str, str, bytes]]) -> None:
        errors: list[str] = []

        def on_delivery(err, _msg):
            if err is not None:
                errors.append(str(err))
                PRODUCER_ERRORS.labels(self.client_id).inc()

        def _run():
            for topic, key, value in messages:
                self._producer.produce(topic, key=key.encode(), value=value, on_delivery=on_delivery)
            remaining = self._producer.flush(15)
            if remaining:
                errors.append(f"{remaining} message(s) non acquittés")
                PRODUCER_ERRORS.labels(self.client_id).inc(remaining)

        started = time.perf_counter()
        PRODUCER_BATCH.labels(self.client_id).observe(len(messages))
        await asyncio.to_thread(_run)
        PRODUCER_SEND_SECONDS.labels(self.client_id).observe(time.perf_counter() - started)
        if errors:
            raise RuntimeError("; ".join(errors))


class OutboxRelay:
    def __init__(self, pool, schema: str, sender, service: str, interval: float = 0.5, batch_size: int = 200):
        self.pool, self.schema, self.sender, self.service = pool, schema, sender, service
        self.interval, self.batch_size = interval, batch_size

    async def relay_once(self) -> int:
        async with self.pool.connection() as conn:
            async with conn.transaction():
                cur = await conn.execute(
                    f"SELECT id, topic, key, payload FROM {self.schema}.outbox WHERE published_at IS NULL "
                    f"ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED", (self.batch_size,))
                rows = await cur.fetchall()
                if not rows:
                    return 0
                await self.sender.send([(r["topic"], r["key"], json.dumps(r["payload"], ensure_ascii=False).encode()) for r in rows])
                await conn.execute(f"UPDATE {self.schema}.outbox SET published_at = now() WHERE id = ANY(%s)", ([r["id"] for r in rows],))
        for r in rows:
            PUBLISHED.labels(self.service, r["topic"]).inc()
        return len(rows)

    async def _pending(self) -> int:
        async with self.pool.connection() as conn:
            cur = await conn.execute(f"SELECT count(*) AS n FROM {self.schema}.outbox WHERE published_at IS NULL")
            return (await cur.fetchone())["n"]

    async def run(self) -> None:
        backoff, cleanup_at = self.interval, 0
        loop = asyncio.get_running_loop()
        while True:
            try:
                n = await self.relay_once()
                PENDING.labels(self.service).set(await self._pending())
                backoff = self.interval
                if loop.time() > cleanup_at:
                    cleanup_at = loop.time() + 60
                    async with self.pool.connection() as conn:
                        await conn.execute(f"DELETE FROM {self.schema}.outbox WHERE published_at < now() - interval '1 hour'")
                if n == 0:
                    await asyncio.sleep(self.interval)
            except asyncio.CancelledError:
                raise
            except Exception as exc:     # Kafka indisponible : le service métier continue, on retente
                RELAY_FAILURES.labels(self.service).inc()
                log.error("outbox_relay_failed", extra={"error": str(exc), "retry_in_s": backoff})
                try:
                    PENDING.labels(self.service).set(await self._pending())
                except Exception:
                    pass
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 10)
