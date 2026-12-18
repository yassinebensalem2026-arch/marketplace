from market_common.config import env, env_float, env_int

SERVICE = "orders-service"
DATABASE_URL = lambda: env("DATABASE_URL", required=True)              # noqa: E731
KAFKA_BOOTSTRAP = lambda: env("KAFKA_BOOTSTRAP", "")                   # noqa: E731
AUTH_URL = lambda: env("AUTH_URL", "http://auth-service:8000")         # noqa: E731
CATALOG_URL = lambda: env("CATALOG_URL", "http://catalog-service:8000")        # noqa: E731
INVENTORY_URL = lambda: env("INVENTORY_URL", "http://inventory-service:8000")  # noqa: E731
PAYMENTS_URL = lambda: env("PAYMENTS_URL", "http://payments-service:8000")     # noqa: E731
CLIENT_TIMEOUT_S = lambda: env_float("DOWNSTREAM_TIMEOUT_S", 2.0)      # noqa: E731
BREAKER_THRESHOLD = lambda: env_int("BREAKER_FAILURE_THRESHOLD", 5)    # noqa: E731
BREAKER_RECOVERY_S = lambda: env_float("BREAKER_RECOVERY_S", 10.0)     # noqa: E731
FULFILMENT_ENABLED = lambda: env("FULFILMENT_ENABLED", "true").lower() == "true"  # noqa: E731
TOPIC_ORDERS = "market.orders"
TOPIC_DELIVERIES = "market.deliveries"
