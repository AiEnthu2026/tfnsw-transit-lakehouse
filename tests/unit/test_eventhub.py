import sys, os
sys.path.append(os.path.abspath("../.."))
from utils.eventhub import kafka_options, feed_secret_name

FAKE = "Endpoint=sb://test-ns.servicebus.windows.net/;SharedAccessKeyName=r;SharedAccessKey=k;EntityPath=t"


def test_kafka_options_builds_event_hubs_endpoint():
    opts = kafka_options(FAKE)
    assert opts["kafka.bootstrap.servers"] == "test-ns.servicebus.windows.net:9093", \
        "FAIL: bootstrap server should be the namespace host on port 9093"
    assert 'username="$ConnectionString"' in opts["kafka.sasl.jaas.config"], \
        "FAIL: Event Hubs expects the literal $ConnectionString username"
    assert opts["kafka.security.protocol"] == "SASL_SSL"
    print("PASS: kafka_options builds Event Hubs connection settings")


def test_feed_secret_name_follows_convention():
    assert feed_secret_name("vehicle-positions", "send") == "eventhub-vehicle-positions-send", \
        "FAIL: secret name must match the Terraform naming convention"