"""Derived PNG of the saved A3 zones, independent of B6 and external services."""
import base64
from io import BytesIO
from PIL import Image, ImageDraw
from services.run_guard import LOCK
from services.zones import load_zones, _store_path
from services.s1_integration import _atomic_write


COLORS = {'SAFE': '#24c96a', 'ATTENTION': '#eeb22e', 'PROHIBITED': '#ec4050'}


def saved_zones_frame(frame, zones):
    """Return the same PNG that is persisted beside the zones store.

    Never modify the input image, the zones store or the published artifacts.
    Refuse stale snapshots and remove the derived file if there is no current image.
    """
    with LOCK:
        if load_zones() != zones:
            raise ValueError('Zonas mudaram; recarregue o editor.')
        path = _store_path().parent / 'VER6_zonas_salvas.png'
        if not frame or not zones:
            path.unlink(missing_ok=True)
            return None
        image = Image.open(BytesIO(base64.b64decode(frame.split(',', 1)[1]))).convert('RGB')
        draw = ImageDraw.Draw(image)
        for zone in zones:
            pts = [(min(image.width - 1, round(p['x'] * image.width)),
                    min(image.height - 1, round(p['y'] * image.height))) for p in zone['points']]
            color = COLORS.get(zone.get('monitoring', {}).get('risk_level'), '#50b7e8')
            draw.line(pts + [pts[0]], fill=color, width=4)
            draw.text(pts[0], zone['name'], fill=color, stroke_width=1, stroke_fill='black')
        out = BytesIO()
        image.save(out, format='PNG')
        raw = out.getvalue()
        if not path.exists() or path.read_bytes() != raw:
            path.parent.mkdir(parents=True, exist_ok=True)
            _atomic_write(path, raw)
        return raw
