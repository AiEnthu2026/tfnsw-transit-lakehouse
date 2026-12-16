import builtins
import os
import pytest
from pathlib import Path
from pyspark.sql import SparkSession

builtins.spark = SparkSession.builder.getOrCreate()
builtins.CATALOG_NAME = os.environ.get("CATALOG_NAME", "dev")
builtins.SCHEMA_NAME = os.environ.get("SCHEMA_NAME", "tfnsw_transit_platform")

@pytest.fixture(scope="session")
def bundle_root() -> Path:
    start = Path(__file__).resolve().parent
    for parent in (start, *start.parents):
        if (parent / "databricks.yml").is_file():
            return parent
    raise FileNotFoundError(f"databricks.yml not found above {start}")