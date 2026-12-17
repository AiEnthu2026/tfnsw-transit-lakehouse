import os, sys, json, uuid
import pytest
from pyspark.sql import functions as F
from databricks.sdk.runtime import dbutils

TEST_TOPIC = "vehicle-positions-test"
N = 10


def test_eventhub_round_trip(bundle_root):
    sys.path.insert(0, str(bundle_root))
    from utils.eventhub import kafka_options
    from utils.schemas import SCHEMAS

    required = os.environ.get("EVENTHUB_REQUIRED", "true").lower() == "true"
    try:
        conn = dbutils.secrets.get("tfnsw-secrets", "eventhub-test-connection-string")
    except Exception as e:
        if required:
            pytest.fail(f"FAIL: Event Hubs test secret unavailable: {e}")
        pytest.skip("Event Hubs disabled for this environment (EVENTHUB_REQUIRED=false)")
    opts = kafka_options(conn)

    run_id = uuid.uuid4().hex[:12]
    prefix = f"TEST_EH_{run_id}_"
    rows = [(f"{prefix}{i}", "sydneytrains", f"E{i}", json.dumps({"vehicle": {"id": f"{prefix}{i}"}}))
            for i in range(N)]
    sent = (spark.createDataFrame(rows, "key STRING, gtfs_mode STRING, entity_id STRING, raw_json STRING")
            .withColumn("poll_timestamp", F.current_timestamp()))
    (sent.select("key", F.to_json(F.struct("gtfs_mode", "entity_id", "poll_timestamp", "raw_json")).alias("value"))
        .write.format("kafka").options(**opts)
        .option("topic", TEST_TOPIC).option("kafka.acks", "all").save())

    back = (spark.read.format("kafka").options(**opts)
            .option("subscribe", TEST_TOPIC)
            .option("startingOffsets", "earliest").option("endingOffsets", "latest")
            .load()
            .select(F.col("key").cast("string").alias("key"),
                    F.from_json(F.col("value").cast("string"), SCHEMAS["vehicle_positions"]).alias("v"))
            .filter(F.col("key").startswith(prefix))
            .collect())

    assert len(back) == N, f"FAIL: expected {N} messages for run {run_id}, got {len(back)}"
    assert len({r["key"] for r in back}) == N, "FAIL: duplicate keys came back"
    assert all(r["v"]["gtfs_mode"] == "sydneytrains" and r["v"]["raw_json"] for r in back), \
        "FAIL: payload did not round-trip into the shared schema"
    print(f"PASS: {N} messages round-tripped through {TEST_TOPIC} for run {run_id}")