"""Règles d'alerte temps réel (fonctions pures sur des lignes déjà agrégées par Spark).

Chaque alerte reçoit une clé de déduplication DÉTERMINISTE (type + entité + créneau de 5 minutes) : rejouer un micro-batch
après un crash ne crée jamais de doublon -> effet « exactly-once » côté tableau de bord.
"""
from dataclasses import dataclass, field
from datetime import datetime, timezone

BUCKET_SECONDS = 300


@dataclass
class Alert:
    alert_type: str
    severity: str
    entity_id: str
    title: str
    event_time: datetime
    details: dict = field(default_factory=dict)

    def __post_init__(self):
        self.event_time = self.event_time.astimezone(timezone.utc)

    @property
    def dedupe_key(self) -> str:
        return f"{self.alert_type}|{self.entity_id}|{int(self.event_time.timestamp() // BUCKET_SECONDS)}"


def stock_alerts(rows: list[dict], names: dict[int, str] | None = None, low_quantity: int = 10, eta_minutes: float = 30.0) -> list[Alert]:
    """Rupture proche : stock très bas OU rupture prévue dans moins de `eta_minutes` au rythme de vente de la fenêtre."""
    out = []
    for r in rows:
        eta = r.get("minutes_to_stockout")
        low = r["quantity"] <= low_quantity
        soon = eta is not None and eta <= eta_minutes
        if low or soon:
            name = (names or {}).get(r["product_id"], f"Produit #{r['product_id']}")
            out.append(Alert("stock_out_imminent", "critical" if (r["quantity"] <= low_quantity // 2 or (eta is not None and eta <= 10)) else "warning",
                             str(r["product_id"]), f"Rupture de stock imminente — {name}", r["window_end"],
                             {"product_id": r["product_id"], "quantity": r["quantity"], "minutes_to_stockout": eta, "units_window": r.get("units_window")}))
    return out


def saturation_alerts(rows: list[dict], threshold_pct: float = 90.0) -> list[Alert]:
    return [Alert("warehouse_saturation", "warning", str(r["warehouse_id"]), f"Entrepôt {r['warehouse_id']} saturé — {float(r['fill_pct']):.1f} % de remplissage",
                  r["window_end"], {"warehouse_id": r["warehouse_id"], "fill_pct": float(r["fill_pct"]), "units": r["units"], "capacity": r["capacity"]})
            for r in rows if r["fill_pct"] is not None and float(r["fill_pct"]) > threshold_pct]


def payment_failure_alerts(rows: list[dict], min_failed: int = 3, min_ratio: float = 0.3) -> list[Alert]:
    out = []
    for r in rows:
        if r["orders"] and r["failed_payments"] >= min_failed and r["failed_payments"] / r["orders"] >= min_ratio:
            out.append(Alert("payment_failure_spike", "warning", "payments", f"Échecs de paiement en hausse — {r['failed_payments']} sur {r['orders']} commandes en 1 min",
                             r["window_end"], {"failed": r["failed_payments"], "orders": r["orders"]}))
    return out
