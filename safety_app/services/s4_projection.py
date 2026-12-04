"""Independent, optional S4 projection consumer; never competes with A3 event processing."""
import json
import os
from threading import Event, Thread

from services.clip_catalog import CLIP_TOPIC
from services.logging_config import record
from services.s1_integration import kafka_settings_from_env
from services.offset_batch import OffsetBatch


class S4Projection:
    def __init__(self, brokers, catalog):
        self.brokers = brokers
        self.catalog = catalog
        self.stop_event = Event()
        self.thread = None

    def start(self):
        if self.thread and self.thread.is_alive():
            return
        self.stop_event.clear()
        self.thread = Thread(target=self._run, name='a3-s4-catalog', daemon=True)
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=3)

    def _run(self):
        while not self.stop_event.is_set():
            consumer = None
            try:
                from confluent_kafka import Consumer, TopicPartition
                group = os.getenv('A3_KAFKA_CONSUMER_GROUP', 'a3-ver6-homologacao-live-v1') + '-s4-catalog'
                consumer = Consumer({**kafka_settings_from_env(), 'bootstrap.servers': self.brokers,
                    'group.id': group, 'auto.offset.reset': 'latest', 'enable.auto.commit': False,
                    'enable.auto.offset.store': False, 'allow.auto.create.topics': False})
                batch = OffsetBatch(consumer, TopicPartition)
                consumer.subscribe([CLIP_TOPIC], on_revoke=batch.revoke, on_lost=batch.lost)
                while not self.stop_event.is_set():
                    msg = consumer.poll(0.2)
                    if msg is None:
                        batch.flush()
                        continue
                    if msg.error():
                        raise RuntimeError(str(msg.error()))
                    try:
                        data = json.loads(msg.value())
                        if isinstance(data, dict):
                            self.catalog.record_event(data)
                    except (ValueError, TypeError, KeyError, UnicodeDecodeError) as exc:
                        record('A3/S4', 'Descritor rejeitado', exc, 'WARNING')
                    batch.processed(msg)
                    batch.flush()
                batch.flush(force=True)
            except Exception as exc:
                record('A3/S4', 'Catálogo de evidências indisponível', exc, 'WARNING')
            finally:
                if consumer is not None:
                    try:
                        consumer.close()
                    except Exception as exc:
                        record('A3/S4', 'Encerramento do catálogo', exc, 'WARNING')
            self.stop_event.wait(5)
