import json, uuid
from pyspark.sql import functions as F

from utils.schemas import SCHEMAS

TEST_TOPIC = "vehicle-positions-test"
N = 10


def test_eventhub_round_trip(eventhub_test_options):
    
    run_id = uuid.uuid4().hex[:12]
    prefix = f"TEST_EH_{run_id}_"
    rows = [(f"{prefix}{i}", "sydneytrains", f"E{i}", json.dumps({"vehicle": {"id": f"{prefix}{i}"}}))
            for i in range(N)]
    sent = (spark.createDataFrame(rows, "key STRING, gtfs_mode STRING, entity_id STRING, raw_json STRING")
            .withColumn("poll_timestamp", F.current_timestamp()))
    (sent.select("key", F.to_json(F.struct("gtfs_mode", "entity_id", "poll_timestamp", "raw_json")).alias("value"))
        .write.format("kafka").options(**eventhub_test_options)
        .option("topic", TEST_TOPIC).option("kafka.acks", "all").save())

    back = (spark.read.format("kafka").options(**eventhub_test_options)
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