"""Manual VER6 control, following I1 develop 3b2a9cc. No A3 runtime imports.

Run manually; no force/preemption, no assumed acknowledgment from I1.
"""
import argparse
import json
import math
import signal
import sys
import threading
import time
from pathlib import Path

# Support direct execution and import by the offline suite.
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.local_env import read_settings, broker_from

TOPIC = 'ods.i1.command'
SQUAD = 'VER6'
SECURITY_ENV = {
    'A3_KAFKA_SECURITY_PROTOCOL': 'security.protocol',
    'A3_KAFKA_SASL_MECHANISM': 'sasl.mechanism',
    'A3_KAFKA_SASL_USERNAME': 'sasl.username',
    'A3_KAFKA_SASL_PASSWORD': 'sasl.password',
    'A3_KAFKA_SSL_CA_LOCATION': 'ssl.ca.location',
}


def positive_number(value):
    n = float(value)
    if not math.isfinite(n) or n <= 0:
        raise argparse.ArgumentTypeError('Informe um número finito maior que zero.')
    return n


def positive_int(value):
    n = int(value)
    if n <= 0:
        raise argparse.ArgumentTypeError('Informe um inteiro maior que zero.')
    return n


def build_command(action, ttl_seconds=60, source_id=None, source=None, max_frames=None):
    action = action.upper()
    if action not in ('START', 'HEARTBEAT', 'STOP'):
        raise ValueError('Ação não suportada pelo I1')
    cmd = {'action': action, 'squad': SQUAD}
    if action in ('START', 'HEARTBEAT'):
        if isinstance(ttl_seconds, bool) or not isinstance(ttl_seconds, (int, float)) or not math.isfinite(ttl_seconds) or ttl_seconds <= 0:
            raise ValueError('ttl_seconds deve ser finito e maior que zero')
        cmd['ttl_seconds'] = ttl_seconds
    if action == 'START':
        if source_id is not None:
            if not isinstance(source_id, str) or not source_id.strip():
                raise ValueError('source_id deve ser texto não vazio')
            cmd['source_id'] = source_id.strip()
        if source is not None:
            if not isinstance(source, str) or not source.strip():
                raise ValueError('source deve ser texto não vazio')
            cmd['source'] = source.strip()
        if max_frames is not None:
            if type(max_frames) is not int or max_frames <= 0:
                raise ValueError('max_frames deve ser inteiro positivo')
            cmd['max_frames'] = max_frames
    return cmd


def create_producer(broker):
    from confluent_kafka import Producer
    opts = {'bootstrap.servers': broker, 'acks': 'all', 'enable.idempotence': True,
            'message.timeout.ms': 5000, 'socket.timeout.ms': 3000}
    settings = read_settings()
    opts.update({target: settings[name] for name, target in SECURITY_ENV.items() if settings.get(name)})
    return Producer(opts)


def send_command(producer, command, timeout=6):
    """A successful delivery is only a broker acknowledgment, not a GPU lease."""
    deliveries = []
    producer.produce(TOPIC, key=SQUAD.encode('utf-8'),
        value=json.dumps(command, ensure_ascii=False, allow_nan=False).encode('utf-8'),
        on_delivery=lambda err, _msg: deliveries.append(err))
    remaining = producer.flush(timeout)
    if remaining or len(deliveries) != 1 or deliveries[0] is not None:
        raise RuntimeError(f'Kafka não confirmou a entrega do comando; o estado da sessão é desconhecido. Motivo: {deliveries[0] if deliveries and deliveries[0] is not None else "timeout/sem confirmação"}')


def parser():
    p = argparse.ArgumentParser(description='Solicita o I1 para VER6/A3, sem alterar o A3.')
    p.add_argument('action', choices=('start', 'heartbeat', 'stop', 'hold'))
    p.add_argument('--broker', default=broker_from(read_settings()),
        help='Broker; por padrão, usa safety_app/.env ou a variável de ambiente.')
    p.add_argument('--source-id', default=None,
        help='Sobrescrita explícita para arquivo, somente se acordada com MOD-1. Omitido: padrão do I1 (VER6); SHM usa o P4. A3_SOURCE_ID não é enviado automaticamente.')
    p.add_argument('--source', help='Fonte na Jetson (opcional); omitido: vídeo da equipe configurado no I1.')
    p.add_argument('--ttl', type=positive_number, default=60)
    p.add_argument('--interval', type=positive_number, default=20,
        help='Intervalo de renovação no modo hold, em segundos.')
    p.add_argument('--renew', choices=('start', 'heartbeat'), default='start',
        help='START renova e solicita novamente após EOF; HEARTBEAT só renova sessão ativa.')
    p.add_argument('--duration', type=positive_number, help='Duração máxima do hold; sem valor, encerre com Ctrl+C.')
    p.add_argument('--max-frames', type=positive_int, help='Limite de quadros por execução no I1.')
    p.add_argument('--dry-run', action='store_true', help='Mostra os JSONs; não se conecta ao Kafka.')
    return p


def main(argv=None, producer_factory=create_producer):
    p = parser()
    args = p.parse_args(argv)
    if args.action == 'hold' and args.interval >= args.ttl:
        p.error('--interval deve ser menor que --ttl')
    if args.duration is not None and args.action != 'hold':
        p.error('--duration só pode ser utilizado com hold')
    action = 'START' if args.action == 'hold' else args.action.upper()
    try:
        initial = build_command(action, args.ttl, args.source_id, args.source, args.max_frames)
        renewal = (initial if args.renew == 'start' else build_command('HEARTBEAT', args.ttl))
    except ValueError as exc:
        p.error(str(exc))
    if args.dry_run:
        print(json.dumps(initial, ensure_ascii=False))
        if args.action == 'hold':
            print('Renovação:', json.dumps(renewal, ensure_ascii=False))
            print('Encerramento:', json.dumps(build_command('STOP'), ensure_ascii=False))
        return 0
    if not args.broker.strip():
        p.error('Informe --broker ou configure A3_KAFKA_BOOTSTRAP_SERVERS no .env.')
    try:
        producer = producer_factory(args.broker.strip())
    except Exception as exc:
        print(f'Não foi possível criar o produtor Kafka ({type(exc).__name__}).', file=sys.stderr)
        return 1
    if args.action != 'hold':
        try:
            send_command(producer, initial)
            print(f'{action} entregue ao Kafka. I1/fila/GPU ainda não confirmados.')
            return 0
        except Exception as exc:
            print(f'Falha ou entrega não confirmada ({type(exc).__name__}).', file=sys.stderr)
            return 1

    stopped = threading.Event()
    previous_sigterm = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGTERM, lambda *_: stopped.set())
    result = 0
    try:
        send_command(producer, initial)
        print('START entregue ao Kafka. Aguardando o processamento FIFO; Ctrl+C encerra e envia STOP.', flush=True)
        deadline = time.monotonic() + args.duration if args.duration else None
        while not stopped.is_set():
            wait_for = args.interval if deadline is None else min(args.interval, max(0, deadline - time.monotonic()))
            if stopped.wait(wait_for) or (deadline is not None and time.monotonic() >= deadline):
                break
            send_command(producer, renewal)
            print(f'{renewal["action"]} entregue ao Kafka (não é ACK de sessão ativa).', flush=True)
    except KeyboardInterrupt:
        print('\nEncerramento solicitado.', flush=True)
    except Exception as exc:
        print(f'Falha ou entrega não confirmada ({type(exc).__name__}); tentando STOP.', file=sys.stderr)
        result = 1
    finally:
        try:
            send_command(producer, build_command('STOP'))
            print('STOP entregue ao Kafka. Confirme a liberação nos logs do I1.', flush=True)
        except (Exception, KeyboardInterrupt):
            print('STOP não confirmado. Reenvie stop manualmente; uma solicitação na fila pode permanecer.', file=sys.stderr)
            result = 1
        signal.signal(signal.SIGTERM, previous_sigterm)
    return result


if __name__ == '__main__':
    sys.exit(main())
