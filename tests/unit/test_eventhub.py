import sys, os
sys.path.append(os.path.abspath("../.."))
from utils.eventhub import kafka_options

FAKE = "Endpoint=sb://test-ns.servicebus.windows.net/;SharedAccessKeyName=r;SharedAccessKey=k;EntityPath=t"


def test_kafka_options_builds_event_hubs_endpoint():
    opts = kafka_options(FAKE)
    assert opts["kafka.bootstrap.servers"] == "test-ns.servicebus.windows.net:9093", \
        "FAIL: bootstrap server should be the namespace host on port 9093"
    assert 'username="$ConnectionString"' in opts["kafka.sasl.jaas.config"], \
        "FAIL: Event Hubs expects the literal $ConnectionString username"
    assert opts["kafka.security.protocol"] == "SASL_SSL"
    print("PASS: kafka_options builds Event Hubs connection settings")