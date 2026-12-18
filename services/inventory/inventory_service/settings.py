from market_common.config import env

SERVICE = "inventory-service"
DATABASE_URL = lambda: env("DATABASE_URL", required=True)       # noqa: E731
KAFKA_BOOTSTRAP = lambda: env("KAFKA_BOOTSTRAP", "")            # noqa: E731  (vide = pas de publication)
TOPIC_STOCK = "market.stock"
SATURATION_THRESHOLD_PCT = 90.0
