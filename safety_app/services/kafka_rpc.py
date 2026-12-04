"""Correlated 6c CMD/RPL exchange over Kafka (JSON only, never video).

Works with an unmodified B3 broker. One temporary reply consumer per request.
The command is published only after a reply-topic assignment is established.
"""
import json
from time import monotonic
from uuid import uuid4

from services.s1_integration import kafka_settings_from_env
from services.logging_config import record


def request_reply(envelope, request_topic, reply_topic=None, brokers=None, timeout=8):
	if not brokers:
		raise ValueError('Kafka brokers are required')
	if envelope.get('message_type') not in ('command', 'query') or not envelope.get('target'):
		raise ValueError('Expected a 6c command/query with target')
	if not isinstance(envelope.get('message_id'), str):
		raise ValueError('Missing request message_id')
	from confluent_kafka import Consumer, Producer
	reply_topic = reply_topic or (request_topic + '.reply')
	settings = {'bootstrap.servers': brokers, **kafka_settings_from_env()}
	record(envelope['target'], request_topic, f'Solicitação {envelope["message_id"]}; reply={reply_topic}')
	consumer = Consumer({**settings, 'group.id': f'a3-rpc-{uuid4()}',
		'auto.offset.reset': 'latest', 'enable.auto.commit': False, 'enable.auto.offset.store': False, 'allow.auto.create.topics': False})
	producer = Producer({**settings, 'acks': 'all', 'enable.idempotence': True, 'allow.auto.create.topics': False})
	deadline = monotonic() + float(timeout)
	# S4 uses an explicit end-offset snapshot BEFORE the query is published.
	# Retain the tested S2/S3 RPC path unchanged.
	is_s4 = request_topic == "ods.s4.clip.query"
	try:
		if is_s4:
			from confluent_kafka import TopicPartition
			connect_deadline = monotonic() + 10
			metadata = consumer.list_topics(timeout=5)
			topic_info = metadata.topics.get(reply_topic)
			if topic_info is None or topic_info.error or not topic_info.partitions:
				raise RuntimeError(f'Reply topic unavailable: {reply_topic}')
			positions = []
			for partition in sorted(topic_info.partitions):
				remaining = connect_deadline - monotonic()
				if remaining <= 0:
					raise TimeoutError(f'Offset initialization timed out: {reply_topic}')
				_, end = consumer.get_watermark_offsets(TopicPartition(reply_topic, partition), timeout=remaining, cached=False)
				positions.append(TopicPartition(reply_topic, partition, end))
			consumer.assign(positions)
			deadline = monotonic() + float(timeout) + 3
		else:
			consumer.subscribe([reply_topic])
			while not consumer.assignment() and monotonic() < deadline:
				consumer.poll(0.15)
			if not consumer.assignment():
				raise TimeoutError(f'No consumer assignment for {reply_topic}')
		def send():
			deliveries = []
			producer.produce(request_topic, json.dumps(envelope, ensure_ascii=False).encode('utf-8'),
				on_delivery=lambda error, _msg: deliveries.append(error))
			if producer.flush(max(0.01, min(3, deadline - monotonic()))) != 0 or deliveries != [None]:
				raise TimeoutError(f'Kafka did not confirm publication on {request_topic}')
			return monotonic()
		first_sent = send()
		if is_s4:
			record("S4", request_topic, f"Kafka confirmou entrega da consulta; message_id={envelope['message_id']}")
			deadline = first_sent + float(timeout)
		retried = False
		while monotonic() < deadline:
			if request_topic == 'ods.s2.rules.command' and not retried and monotonic() >= first_sent + max(0.2, (deadline-first_sent)/2):
				retried = True
				record('S2', request_topic, f'Reenvio RPC idempotente message_id={envelope["message_id"]}')
				send()
			msg = consumer.poll(min(0.5, max(0.01, deadline - monotonic())))
			if msg is None:
				continue
			if msg.error():
				raise RuntimeError(str(msg.error()))
			try:
				reply = json.loads(msg.value())
			except (TypeError, ValueError, UnicodeDecodeError):
				continue
			if (not isinstance(reply, dict) or reply.get('schema') != reply_topic
					or reply.get('correlation_id') != envelope['message_id']
					or reply.get('producer') != envelope['target']):
				continue
			if reply.get('message_type') != 'reply' or not isinstance(reply.get('payload'), dict):
				continue
			record(envelope['target'], reply_topic, f'correlation_id={envelope["message_id"]}; status={reply["payload"].get("status", "não informado")}; latency_ms={round((monotonic()-first_sent)*1000)}')
			return reply['payload']
		raise TimeoutError(f'No correlated {reply_topic} reply')
	except Exception as exc:
		record(envelope['target'], request_topic, f'message_id={envelope["message_id"]}; {type(exc).__name__}: {exc}', 'ERROR')
		raise
	finally:
		consumer.close()
