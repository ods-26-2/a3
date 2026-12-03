import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

from services.routing_delivery import export_routing

spec = importlib.util.spec_from_file_location('check_integration', Path(__file__).resolve().parents[1] / 'scripts' / 'check_integration.py')
check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check)


class DiagnosticTests(unittest.TestCase):
    def test_source_ids(self):
        self.assertEqual(check.source_ids({'source_id': 'VER6', 'payload': {'source_ids': ['VER6', 'VER3']}}), {'VER6', 'VER3'})
        self.assertEqual(check.source_ids({'payload': {'event_id': 'x'}}), set())
        self.assertEqual(check.source_ids({'payload': {'source_ids': 'VER6'}}), set())

    def test_classes(self):
        self.assertEqual(check.classes({'payload': {'tracks': [{'class': 'pessoa'}, {'class': 'capacete'}]}}), {'pessoa', 'capacete'})

    def test_manual_routing_export(self):
        route = {'routes': [{'event_type': 'ZONE_ENTER', 'min_status': 'CONFIRMED', 'severity': 'HIGH', 'recipients': ['role:supervisor'], 'channels': ['SCREEN'], 'title': 'Entrada', 'message': 'Evento', 'capture': True}]}
        with tempfile.TemporaryDirectory() as tmp:
            result = export_routing(route, 'routing-a3-9', tmp)
            self.assertEqual(json.loads(result['content']), route)
            self.assertEqual(result['sha256'], hashlib.sha256(Path(result['path']).read_bytes()).hexdigest())
            self.assertEqual(result, export_routing(route, 'routing-a3-9', tmp))
            self.assertEqual(len(list(Path(tmp).iterdir())), 1)
            route['routes'][0]['title'] = 'Outro'
            with self.assertRaises(ValueError):
                export_routing(route, 'routing-a3-9', tmp)
            with self.assertRaises(ValueError):
                export_routing(route, '../bad', tmp)
