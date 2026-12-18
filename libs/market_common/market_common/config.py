import os


def env(name: str, default: str | None = None, required: bool = False) -> str:
    """Lit une variable d'environnement. Les secrets ne sont jamais codés en dur : ils viennent du .env."""
    value = os.environ.get(name, default)
    if required and (value is None or value == ""):
        raise RuntimeError(f"Variable d'environnement obligatoire absente : {name}")
    return value  # type: ignore[return-value]


def env_int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def env_float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))
