def kafka_options(connection_string: str) -> dict:
    host = connection_string.split("Endpoint=sb://")[1].split("/")[0]
    return {
        "kafka.bootstrap.servers": f"{host}:9093",
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": (
            "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
            f'username="$ConnectionString" password="{connection_string}";'
        ),
    }

def feed_secret_name(topic: str, role: str) -> str:
    return f"eventhub-{topic}-{role}"