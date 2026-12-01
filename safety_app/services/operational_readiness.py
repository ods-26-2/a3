"""Preflight for A3 production operation; never substitutes demo policy or data."""
import os
from pathlib import Path

from services.kafka_config import get_kafka_bootstrap_servers
from services.risk_policy import DEFAULT_PATH, load_policy
from services.zones import load_zones

def operational_readiness():
    errors = []
    brokers = get_kafka_bootstrap_servers()
    if not brokers:
        errors.append('Configure A3_KAFKA_BOOTSTRAP_SERVERS com o cluster Kafka compartilhado.')
    s4_base = os.getenv('A3_S4_HTTP_BASE_URL', '').strip()
    if not s4_base.startswith(('http://', 'https://')):
        errors.append('Configure A3_S4_HTTP_BASE_URL com a URL HTTP acessível do S4.')
    registry = os.getenv('A3_S1_REGISTRY_DIR', '').strip()
    if not registry:
        errors.append('Configure A3_S1_REGISTRY_DIR para o registro compartilhado com S1.')
    elif not Path(registry).expanduser().is_dir():
        errors.append(f'O registro compartilhado A3/S1 não está montado: {registry}')
    policy_path = Path(os.getenv('A3_RISK_POLICY_PATH', str(DEFAULT_PATH))).expanduser()
    if not policy_path.is_file():
        errors.append('Não existe política A3 operacional salva. Configure e salve a matriz de risco; o baseline demonstrativo não será usado para processar eventos.')
    else:
        try:
            policy = load_policy()
            zones = load_zones()
            if not zones:
                errors.append('Nenhuma zona real foi confirmada no editor B6.2.')
            missing = [zone['zone_id'] for zone in zones
                if policy.get('zones', {}).get(zone['zone_id'], {}).get('risk_level') not in ('SAFE', 'ATTENTION', 'PROHIBITED')]
            if missing:
                errors.append('Defina o nível de risco A3 para todas as zonas: ' + ', '.join(missing))
        except Exception as exc:
            errors.append(f'Política ou zonas inválidas: {exc}')
    return errors
