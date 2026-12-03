"""Extract a local reference frame without modifying the B6 vendor module."""
import base64
import os
import subprocess
from pathlib import Path
from functools import lru_cache
from services.logging_config import record


def reference_frame():
    root = Path(os.getenv('A3_VIDEO_DIR', str(Path(__file__).resolve().parents[1] / 'videos')))
    path = root / 'VER6.mp4'
    if not path.is_file():
        record('A3', 'Vídeo local', f'Arquivo ausente: {path}', 'WARNING')
        return None
    return _decode(str(path), path.stat().st_mtime_ns, path.stat().st_size)


@lru_cache(maxsize=2)
def _decode(path, mtime, size):
    try:
        result = subprocess.run(['ffmpeg', '-v', 'error', '-i', str(path), '-frames:v', '1', '-f', 'image2pipe', '-vcodec', 'png', '-'], capture_output=True, check=True, timeout=20)
        record('A3', 'Vídeo local', f'Quadro extraído de {path}')
        return 'data:image/png;base64,' + base64.b64encode(result.stdout).decode('ascii') if result.stdout else None
    except (OSError, subprocess.SubprocessError) as exc:
        record('A3', 'Decodificar vídeo', f'{type(exc).__name__}: {exc}; {getattr(exc, "stderr", b"")[:300]}', 'ERROR')
        return None
