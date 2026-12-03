"""Explicit delivery modes for A3-owned ZONES; no implicit Kafka activity."""
from services.logging_config import traced, record
import hashlib
import json
import os
import re
from pathlib import Path

from services.s1_integration import DEFAULT_ARTIFACT_ID, _check_artifact
from services.run_guard import configuration_write

DEFAULT_MANUAL_DIR = Path(__file__).resolve().parents[1] / 'data' / 'zones_exports'


def zones_delivery_mode():
    """Legacy explicit registry configuration still selects shared mode.

    New deployments select manual explicitly. A registry URI is not a remote API.
    """
    configured = os.getenv('A3_ZONES_MODE', '').strip().lower()
    if not configured:
        configured = 'shared' if os.getenv('A3_S1_REGISTRY_DIR', '').strip() else 'manual'
    if configured not in ('manual', 'shared', 'http'):
        raise ValueError('A3_ZONES_MODE deve ser manual, shared ou http.')
    return configured


def manual_export_dir():
    value = os.getenv('A3_MANUAL_ZONES_DIR', '').strip()
    return Path(value or DEFAULT_MANUAL_DIR).expanduser().resolve()


@traced('S1', 'Exportação manual ZONES')
@configuration_write
def save_manual_zones(artifact, version, export_dir=None, artifact_id=DEFAULT_ARTIFACT_ID):
    """Save the exact S1-compatible content, without descriptor publication.

    Version must be agreed with the S1 operator; local numbering cannot know
    the versions already deployed on another machine. An existing version may
    be downloaded again only if its bytes are identical.
    """
    _check_artifact(artifact)
    if not isinstance(artifact_id, str) or not re.fullmatch(r'[a-z0-9_-]+', artifact_id):
        raise ValueError('Invalid artifact_id')
    if not isinstance(version, str) or not re.fullmatch(re.escape(artifact_id) + r'-[1-9][0-9]*', version):
        raise ValueError(f'Informe uma versão válida no formato {artifact_id}-N (N >= 1).')
    root = Path(export_dir).expanduser().resolve() if export_dir is not None else manual_export_dir()
    root.mkdir(parents=True, exist_ok=True)
    path = root / f'{version}.json'
    data = (json.dumps(artifact, indent=2, ensure_ascii=False, allow_nan=False) + '\n').encode('utf-8')
    try:
        with path.open('xb') as handle:
            try:
                handle.write(data)
            except OSError:
                # Never delete an existing version owned by another export.
                handle.close()
                path.unlink(missing_ok=True)
                raise
    except FileExistsError:
        if path.read_bytes() != data:
            raise ValueError('A versão já existe com outro conteúdo; escolha uma nova versão acordada com S1.')
    return {'version': version, 'path': str(path), 'sha256': hashlib.sha256(data).hexdigest(), 'content': data}
