import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "lakehouse"))
sys.path.insert(0, str(ROOT / "libs" / "market_common"))
os.environ.setdefault("SPARK_UI_ENABLED", "false")
os.environ.setdefault("SPARK_SHUFFLE_PARTITIONS", "2")
os.environ.setdefault("PG_SPARK_DSN", f"postgresql://spark_writer:s@{os.environ.get('TEST_PG_HOST', '127.0.0.1')}:5432/market")


@pytest.fixture(scope="session")
def spark():
    from jobs.common import build_spark
    s = build_spark("market-tests", delta=False)
    yield s
    s.stop()
