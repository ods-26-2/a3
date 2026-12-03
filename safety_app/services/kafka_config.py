"""Explicit Kafka configuration for the A3 production runtime."""
import os

def get_kafka_bootstrap_servers():
    """Return configured Kafka bootstrap servers; never guess an endpoint."""
    value = os.getenv("A3_KAFKA_BOOTSTRAP_SERVERS") or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "")
    return value.strip()
