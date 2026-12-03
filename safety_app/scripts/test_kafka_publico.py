"""Manual read-only Kafka diagnostic using the configured cluster.

Run from safety_app:
    python scripts/test_kafka_publico.py
    python scripts/test_kafka_publico.py --bootstrap host1:9092,host2:9092
"""
import argparse
import os
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from services.kafka_config import get_kafka_bootstrap_servers
from services.s1_integration import kafka_settings_from_env

def main() -> int:
    parser = argparse.ArgumentParser(description='A3 read-only Kafka metadata diagnostic')
    parser.add_argument('--bootstrap', default=get_kafka_bootstrap_servers(),
        help='Kafka bootstrap.servers; defaults to A3_KAFKA_BOOTSTRAP_SERVERS')
    parser.add_argument('--timeout', type=float, default=5.0)
    args = parser.parse_args()
    if not args.bootstrap.strip():
        parser.error('Configure A3_KAFKA_BOOTSTRAP_SERVERS or pass --bootstrap')
    if not 0 < args.timeout <= 15:
        parser.error('--timeout must be greater than 0 and at most 15')
    try:
        from confluent_kafka.admin import AdminClient
        admin = AdminClient({**kafka_settings_from_env(),
            'bootstrap.servers': args.bootstrap.strip(),
            'client.id': 'a3-manual-connectivity-check',
            'socket.timeout.ms': int(args.timeout * 1000),
            'api.version.request.timeout.ms': int(args.timeout * 1000)})
        metadata = admin.list_topics(timeout=args.timeout)
        print(f'Kafka metadata OK: {len(metadata.brokers)} broker(s), {len(metadata.topics)} topic(s).')
        return 0
    except Exception as exc:
        print(f'Kafka metadata NOT CONFIRMED: {type(exc).__name__}: {exc}')
        return 1

if __name__ == '__main__':
    raise SystemExit(main())
