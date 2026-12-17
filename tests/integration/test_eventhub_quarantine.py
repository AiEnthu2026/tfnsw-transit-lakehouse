import json, uuid
from pyspark.sql import functions as F

from utils.schemas import SCHEMAS
from utils.stream_quality import is_valid_message
    
TEST_TOPIC = "vehicle-positions-test"


def test_broken_messages_are_flagged_for_quarantine(eventhub_test_options):
    
    prefix = f"TEST_EHQ_{uuid.uuid4().hex[:12]}_"
    good = json.dumps({"gtfs_mode": "sydneytrains", "entity_id": "E1",
                       "poll_timestamp": "2026-12-17T00:00:00Z", "raw_json": "{}"})
    missing_field = json.dumps({"gtfs_mode": "sydneytrains", "raw_json": "{}"})
    messages = [
        (f"{prefix}good", good),
        (f"{prefix}malformed", "{this is not json"),
        (f"{prefix}missing_field", missing_field),
    ]
    (spark.createDataFrame(messages, "key STRING, value STRING")
        .write.format("kafka").options(**eventhub_test_options)
        .option("topic", TEST_TOPIC).option("kafka.acks", "all").save())

    back = (spark.read.format("kafka").options(**eventhub_test_options)
            .option("subscribe", TEST_TOPIC)
            .option("startingOffsets", "earliest").option("endingOffsets", "latest")
            .load()
            .select(F.col("key").cast("string").alias("key"),
                    F.from_json(F.col("value").cast("string"), SCHEMAS["vehicle_positions"]).alias("r"))
            .filter(F.col("key").startswith(prefix))
            .withColumn("valid", is_valid_message("r"))
            .collect())

    result = {r["key"].removeprefix(prefix): r["valid"] for r in back}
    assert result == {"good": True, "malformed": False, "missing_field": False}, \
        f"FAIL: quarantine classification wrong: {result}"
    print("PASS: malformed and incomplete messages are flagged for quarantine")