from market_common.config import env, env_int

SERVICE = "auth-service"
DATABASE_URL = lambda: env("DATABASE_URL", required=True)     # noqa: E731  (lu à l'exécution)
ACCESS_TTL = lambda: env_int("ACCESS_TOKEN_TTL_S", 900)       # 15 minutes
REFRESH_TTL = lambda: env_int("REFRESH_TOKEN_TTL_S", 7 * 24 * 3600)
SERVICE_TTL = lambda: env_int("SERVICE_TOKEN_TTL_S", 300)     # jeton court des comptes techniques
BCRYPT_ROUNDS = lambda: env_int("BCRYPT_ROUNDS", 12)
