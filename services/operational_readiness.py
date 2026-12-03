"""Preflight for A3 production operation; never substitutes demo policy or data."""
import os
from pathlib import Path

from services.kafka_config import get_kafka_bootstrap_servers
from services.risk_policy import DEFAULT_PATH
from services.live_configuration import load_live_risk_policy, load_live_delivery_policy, kafka_offset_reset
from services.zones import load_zones
from services.zone_monitoring import configuration_matches
from services.zone_delivery import zones_delivery_mode


def operational_readiness():
    errors = []
    try:
        kafka_offset_reset()
    except ValueError as exc:
        errors.append(str(exc))
    brokers = get_kafka_bootstrap_servers()
    if not brokers:
        errors.append('Configure A3_KAFKA_BOOTSTRAP_SERVERS com o cluster Kafka compartilhado.')
    s4_base = os.getenv('A3_S4_HTTP_BASE_URL', '').strip()
    if not s4_base.startswith(('http://', 'https://')):
        errors.append('Configure A3_S4_HTTP_BASE_URL com a URL HTTP acessível do S4.')
    # In manual mode, delivery of ZONES is external to the A3 process. Do not
    # block its Kafka consumer on a filesystem that lives on another VM.
    # This does NOT assert that S1 has applied the local zones or is online.
    try:
        if zones_delivery_mode() == 'shared':
            registry = os.getenv('A3_S1_REGISTRY_DIR', '').strip()
            if not registry:
                errors.append('Configure A3_S1_REGISTRY_DIR para o modo shared.')
            elif not Path(registry).expanduser().is_dir():
                errors.append(f'O registro compartilhado A3/S1 não está montado: {registry}')
    except ValueError as exc:
        errors.append(str(exc))
    policy_path = Path(os.getenv('A3_RISK_POLICY_PATH', str(DEFAULT_PATH))).expanduser()
    if not policy_path.is_file():
        errors.append('A matriz de referência está preenchida; confirme e salve a política A3 na página Matriz de decisão para ativá-la.')
    else:
        try:
            policy = load_live_risk_policy()
            zones = load_zones()
            if not zones:
                errors.append('Nenhuma zona real foi confirmada no editor B6.2.')
            missing = [zone['zone_id'] for zone in zones
                if policy.get('zones', {}).get(zone['zone_id'], {}).get('risk_level') not in ('SAFE', 'ATTENTION', 'PROHIBITED')]
            if missing:
                errors.append('Defina o nível de risco A3 para todas as zonas: ' + ', '.join(missing))
            stale = [z['zone_id'] for z in zones if 'monitoring' in z and not configuration_matches(policy.get('zones', {}).get(z['zone_id'], {}), z['monitoring'])]
            if stale:
                errors.append('Salve a Matriz de decisão com as condições atualizadas do Editor: ' + ', '.join(stale))
        except Exception as exc:
            errors.append(f'Política ou zonas inválidas: {exc}')
    if (os.getenv('A3_PUBLISH_S3_ALERTS', '0').strip() == '1'
            and os.getenv('A3_S3_COMMANDS_EXCLUSIVE', '0').strip() == '1'):
        try:
            load_live_delivery_policy()
        except (ValueError, OSError, TypeError) as exc:
            errors.append(f'Configure destinatários/canais reais antes de habilitar comandos S3: {exc}')
    return errors
