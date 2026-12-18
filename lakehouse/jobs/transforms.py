"""Transformations Spark PURES (DataFrame -> DataFrame) : mêmes fonctions en batch et en streaming, donc testables sans Kafka ni MinIO.

Toutes les entrées passent par l'enveloppe d'événements commune (contracts/events/envelope.schema.json).
"""
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

# ---------------------------------------------------------------- parsing de l'enveloppe Kafka

def _j(path: str) -> Column:
    return F.get_json_object("value", path)


def parse_envelope(df: DataFrame) -> DataFrame:
    """Colonnes Kafka (key, value, topic, partition, offset, timestamp) -> enveloppe typée. `payload` reste du JSON texte."""
    return df.select(
        _j("$.event_id").alias("event_id"),
        _j("$.event_type").alias("event_type"),
        F.to_timestamp(_j("$.event_time")).alias("event_time"),
        _j("$.producer").alias("producer"),
        F.get_json_object("value", "$.payload").alias("payload"),
        "topic", F.col("timestamp").alias("kafka_timestamp"),
    )


def _p(col: str, path: str, dtype: str = "string") -> Column:
    return F.get_json_object(col, path).cast(dtype)


def order_events(parsed: DataFrame) -> DataFrame:
    return (parsed.filter(F.col("event_type").isin("order_paid", "order_payment_failed", "order_rejected"))
            .select("event_id", "event_time",
                    _p("payload", "$.order_id", "long").alias("order_id"), _p("payload", "$.customer_id", "long").alias("customer_id"),
                    _p("payload", "$.total_cents", "long").alias("total_cents"), _p("payload", "$.status").alias("status"),
                    _p("payload", "$.failure_reason").alias("failure_reason"), "event_type"))


def stock_events(parsed: DataFrame) -> DataFrame:
    return (parsed.filter(F.col("event_type") == "stock_changed")
            .select("event_id", "event_time",
                    _p("payload", "$.product_id", "long").alias("product_id"), _p("payload", "$.warehouse_id", "int").alias("warehouse_id"),
                    _p("payload", "$.delta", "int").alias("delta"), _p("payload", "$.quantity_after", "int").alias("quantity_after"),
                    _p("payload", "$.reason").alias("reason"), _p("payload", "$.order_id", "long").alias("order_id"),
                    _p("payload", "$.warehouse_units", "int").alias("warehouse_units"), _p("payload", "$.warehouse_capacity", "int").alias("warehouse_capacity")))


def delivery_events(parsed: DataFrame) -> DataFrame:
    return (parsed.filter(F.col("event_type") == "delivery_status_changed")
            .select("event_id", "event_time", _p("payload", "$.order_id", "long").alias("order_id"),
                    _p("payload", "$.customer_id", "long").alias("customer_id"), _p("payload", "$.status").alias("status")))


def click_events(parsed: DataFrame) -> DataFrame:
    return (parsed.filter(F.col("topic") == "market.clickstream")
            .select("event_id", "event_time", "event_type", _p("payload", "$.user_id").alias("user_id"),
                    _p("payload", "$.session_id").alias("session_id"), _p("payload", "$.product_id", "long").alias("product_id"),
                    _p("payload", "$.page").alias("page")))


# ---------------------------------------------------------------- agrégats fenêtrés (streaming ET batch)

def _last(value_col: str, time_col: str = "event_time") -> Column:
    """Dernière valeur dans la fenêtre (par heure d'événement) : max sur une structure (time, valeur), supporté en streaming."""
    return F.max(F.struct(F.col(time_col), F.col(value_col))).getField(value_col)


def kpi_windows(orders: DataFrame, window: str = "1 minute") -> DataFrame:
    """Chiffres par fenêtre : commandes, payées, paiements en échec, chiffre d'affaires (centimes)."""
    placed = orders.filter(F.col("event_type").isin("order_paid", "order_payment_failed"))
    return (placed.groupBy(F.window("event_time", window).alias("w"))
            .agg(F.count("*").alias("orders"),
                 F.sum(F.when(F.col("event_type") == "order_paid", 1).otherwise(0)).alias("paid_orders"),
                 F.sum(F.when(F.col("event_type") == "order_payment_failed", 1).otherwise(0)).alias("failed_payments"),
                 F.coalesce(F.sum(F.when(F.col("event_type") == "order_paid", F.col("total_cents"))), F.lit(0)).alias("revenue_cents"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "orders", "paid_orders", "failed_payments", "revenue_cents"))


def click_windows(clicks: DataFrame, window: str = "1 minute") -> DataFrame:
    return (clicks.groupBy(F.window("event_time", window).alias("w"))
            .agg(F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("page_views"),
                 F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("add_to_cart"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "page_views", "add_to_cart"))


def product_velocity(stock: DataFrame, window: str = "5 minutes", slide: str = "30 seconds", window_minutes: float = 5.0) -> DataFrame:
    """Vitesse de vente par produit sur fenêtre glissante + stock restant + minutes avant rupture au rythme actuel."""
    return (stock.groupBy("product_id", F.window("event_time", window, slide).alias("w"))
            .agg(F.coalesce(F.sum(F.when(F.col("reason") == "reserved", -F.col("delta"))), F.lit(0)).cast("int").alias("units_window"),
                 _last("quantity_after").alias("quantity"), F.max("event_time").alias("last_event_time"))
            .select("product_id", F.col("w.end").alias("window_end"), "units_window", "quantity", "last_event_time",
                    F.when(F.col("units_window") > 0, F.round(F.col("quantity") / (F.col("units_window") / F.lit(window_minutes)), 1)).alias("minutes_to_stockout")))


def warehouse_fill(stock: DataFrame, window: str = "1 minute") -> DataFrame:
    """Taux de remplissage = unités stockées ÷ capacité (valeurs portées par l'événement de stock)."""
    return (stock.groupBy("warehouse_id", F.window("event_time", window).alias("w"))
            .agg(_last("warehouse_units").alias("units"), _last("warehouse_capacity").alias("capacity"))
            .select("warehouse_id", F.col("w.end").alias("window_end"), "units", "capacity",
                    F.round(F.col("units") * 100.0 / F.col("capacity"), 1).alias("fill_pct")))


# ---------------------------------------------------------------- données personnelles

def pseudonymize_customers(customers: DataFrame, salt: str) -> DataFrame:
    """RGPD : dès la zone staging, l'email est remplacé par un code irréversible (SHA-256 salé) et le nom disparaît."""
    h = F.sha2(F.concat(F.lower(F.trim(F.col("email"))), F.lit(salt)), 256)
    return customers.select(F.col("id").alias("customer_id"), F.substring(h, 1, 20).alias("customer_pseudo_id"), "created_at")


# ---------------------------------------------------------------- qualité des données

class Rule:
    """`valid` : expression booléenne vraie quand la ligne respecte la règle (NULL = non respectée)."""

    def __init__(self, name: str, valid: Column):
        self.name, self.valid = name, valid


def apply_rules(df: DataFrame, rules: list[Rule], unique_key: list[str] | None = None) -> tuple[DataFrame, DataFrame, list[dict]]:
    """Sépare les lignes valides des lignes en erreur (mises de côté en quarantaine, jamais perdues) et produit le rapport."""
    flags = [F.when(F.coalesce(r.valid, F.lit(False)), F.lit(None)).otherwise(F.lit(r.name)) for r in rules]
    work = df
    if unique_key:
        work = work.withColumn("_dup", F.count(F.lit(1)).over(Window.partitionBy(*unique_key)) > 1)
        flags.append(F.when(F.col("_dup"), F.lit("unique_" + "_".join(unique_key))))
    flagged = work.withColumn("_failed_rules", F.filter(F.array(*flags), lambda x: x.isNotNull()))
    cached = flagged.cache()
    valid = cached.filter(F.size("_failed_rules") == 0).drop("_failed_rules", "_dup")
    invalid = cached.filter(F.size("_failed_rules") > 0).drop("_dup")
    checked = cached.count()
    names = [r.name for r in rules] + (["unique_" + "_".join(unique_key)] if unique_key else [])
    row = cached.agg(*[F.sum(F.when(F.array_contains("_failed_rules", n), 1).otherwise(0)).alias(n) for n in names]).collect()[0]
    report = [{"rule": n, "checked": checked, "failed": int(row[n] or 0),
               "pass_rate": round(100.0 * (checked - int(row[n] or 0)) / checked, 2) if checked else 100.0} for n in names]
    return valid, invalid, report
