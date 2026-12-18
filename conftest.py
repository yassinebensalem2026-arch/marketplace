"""Configuration pytest commune : chemins des services, variables d'environnement de test, fixture de jetons.

Les tests d'intégration utilisent un vrai PostgreSQL initialisé avec data/postgres/init/*.sql
(voir scripts/init_test_db.sh). Hôte configurable : TEST_PG_HOST (défaut 127.0.0.1).
"""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parent
sys.path.insert(0, str(ROOT))
for svc in ("auth", "orders", "inventory", "payments", "catalog", "dashboard"):
    sys.path.insert(0, str(ROOT / "services" / svc))
sys.path.insert(0, str(ROOT / "libs" / "market_common"))

from testsupport import make_token  # noqa: E402  (positionne aussi les variables d'environnement de test)


@pytest.fixture
def bearer():
    def _bearer(*roles, sub="tester@market.test", ttl=600):
        return {"Authorization": f"Bearer {make_token(roles, sub, ttl)}"}
    return _bearer
