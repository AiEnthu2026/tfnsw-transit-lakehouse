import builtins
import os
import pytest
import sys
from pathlib import Path
from pyspark.sql import SparkSession


_BUNDLE_ROOT = next(p for p in Path(__file__).resolve().parents if (p / "databricks.yml").is_file())
if str(_BUNDLE_ROOT) not in sys.path:
    sys.path.insert(0, str(_BUNDLE_ROOT))

builtins.spark = SparkSession.builder.getOrCreate()
builtins.CATALOG_NAME = os.environ.get("CATALOG_NAME", "dev")
builtins.SCHEMA_NAME = os.environ.get("SCHEMA_NAME", "tfnsw_transit_platform")

@pytest.fixture(scope="session")
def bundle_root() -> Path:
    return _BUNDLE_ROOT

@pytest.fixture(scope="session")
def eventhub_test_options():
    from databricks.sdk.runtime import dbutils    
    from utils.eventhub import kafka_options
    
    required = os.environ.get("EVENTHUB_REQUIRED", "true").lower() == "true"
    try:
        conn = dbutils.secrets.get("tfnsw-secrets", "eventhub-test-connection-string")
    except Exception as e:
        if required:
            pytest.fail(f"FAIL: Event Hubs test secret unavailable: {e}")
        pytest.skip("Event Hubs disabled for this environment (EVENTHUB_REQUIRED=false)")
    return kafka_options(conn)