"""Explicit local ROUTING handoff to the S3 operator. No Kafka publication."""
import hashlib
import json
import re
from pathlib import Path

from services.routing_policy import validate_routing

DEFAULT_ROUTING_EXPORT_DIR = Path(__file__).resolve().parents[1] / 'data' / 'routing_exports'


def export_routing(content, version, export_dir=DEFAULT_ROUTING_EXPORT_DIR):
    validated = validate_routing(content)
    if not isinstance(version, str) or not re.fullmatch(r'routing-a3-[1-9][0-9]*', version):
        raise ValueError('Informe uma versao acordada no formato routing-a3-N.')
    data = (json.dumps(validated, ensure_ascii=False, indent=2, allow_nan=False) + '\n').encode('utf-8')
    root = Path(export_dir).expanduser().resolve()
    root.mkdir(parents=True, exist_ok=True)
    path = root / (version + '.json')
    try:
        with path.open('xb') as handle:
            try:
                handle.write(data)
            except OSError:
                handle.close()
                path.unlink(missing_ok=True)
                raise
    except FileExistsError:
        if path.read_bytes() != data:
            raise ValueError('Versao ROUTING existente com outro conteudo. Escolha uma nova versao acordada.')
    return {'version': version, 'path': str(path), 'sha256': hashlib.sha256(data).hexdigest(), 'content': data}
