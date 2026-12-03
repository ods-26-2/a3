"""Cloud fresh configuration and annotated frame; no live broker or VM."""
import base64
from io import BytesIO
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from PIL import Image
from services import remote_zones as remote, rules_sync as rs
from services.zone_preview import saved_zones_frame
from services.zones import load_zones, save_one_zone, delete_one_zone


class CloudFreshZonesTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        env = patch.dict(os.environ, {'A3_ZONES_PATH': str(self.root / 'zones.json'),
            'A3_RULES_REGISTRY_DIR': str(self.root / 'rules'), 'A3_REGISTRY_BASE_URL': 'http://10.158.0.3:8502',
            'A3_SOURCE_ID': 'VER6', 'A3_S1_ARTIFACT_ID': 'zones-a3', 'A3_RULES_MIN_VERSION': '1'})
        env.start(); self.addCleanup(env.stop)

    def test_cloud_floor_does_not_import_or_publish(self):
        result = {'descriptors': {'zones-a3-4': {}}, 'observed': ['zones-a3-6','zones-a8-99'],
                  'rules_floor': 8, 'notes': ['Histórico parcial']}
        with patch.object(remote, 'discover', return_value=result) as discover, \
                patch('services.s1_integration._send') as send, patch.object(remote, 'download_descriptor') as download:
            self.assertEqual(remote.cloud_publication_floor('fake','zones-a3',3), (7,8,['Histórico parcial']))
            discover.assert_called_once_with('fake',require_rules_history=True)
            send.assert_not_called(); download.assert_not_called()
        self.assertEqual(load_zones(), [])
        self.assertEqual(rs.state()['remote_rules_floor'], 8)

    def test_cloud_preserves_higher_configured_and_persisted_floors(self):
        remote.update_rules_floor(19)
        with patch.object(remote, 'discover', return_value={'descriptors':{},'observed':[], 'rules_floor':8, 'notes':[]}):
            self.assertEqual(remote.cloud_publication_floor('fake','zones-a3',20), (20,19,[]))

    def test_legacy_env_does_not_reuse_known_old_zones_version(self):
        with patch.object(remote, 'discover', return_value={'descriptors':{},'observed':[], 'rules_floor':1, 'notes':[]}):
            self.assertEqual(remote.cloud_publication_floor('fake','zones-a3',3), (5,1,[]))

    def test_missing_rules_history_blocks_publication(self):
        with patch.object(remote,'read_tail',side_effect=[([],False),RuntimeError('unavailable')]):
            with self.assertRaisesRegex(RuntimeError,'histórico RULES'):
                remote.cloud_publication_floor('fake','zones-a3',5)
        self.assertFalse(rs.state_path().exists())

    def test_local_never_queries_cloud_publication_floor(self):
        with patch.dict(os.environ,{'A3_REGISTRY_BASE_URL':'http://localhost:8502'}), patch.object(remote,'discover') as discover:
            with self.assertRaises(ValueError): remote.cloud_publication_floor('fake','zones-a3',5)
            discover.assert_not_called()

    def test_saved_frame_contains_both_zones_and_tracks_deletion(self):
        raw = BytesIO(); Image.new('RGB',(100,100),'black').save(raw,'PNG')
        frame = 'data:image/png;base64,' + base64.b64encode(raw.getvalue()).decode()
        first = save_one_zone([], {'points':[{'x':.1,'y':.1},{'x':.4,'y':.1},{'x':.4,'y':.4}]},
            'Primeira', {'risk_level':'ATTENTION','max_people':3,'dwell_seconds':0,'person_class':'pessoa'})
        second = save_one_zone(load_zones(), {'points':[{'x':.6,'y':.6},{'x':.9,'y':.6},{'x':.9,'y':.9}]},
            'Segunda', {'risk_level':'PROHIBITED','max_people':0,'dwell_seconds':0,'person_class':'pessoa'})
        data = saved_zones_frame(frame,load_zones()); path = self.root/'VER6_zonas_salvas.png'
        self.assertEqual(path.read_bytes(),data)
        image=Image.open(BytesIO(data)); self.assertEqual(image.getpixel((25,10)),(238,178,46)); self.assertEqual(image.getpixel((75,60)),(236,64,80))
        self.assertEqual(load_zones(),[first,second])
        with self.assertRaises(ValueError): saved_zones_frame(frame,[first])
        delete_one_zone(load_zones(),second['zone_id'])
        image=Image.open(BytesIO(saved_zones_frame(frame,load_zones())))
        self.assertEqual(image.getpixel((75,60)),(0,0,0))
        delete_one_zone(load_zones(),first['zone_id'])
        self.assertIsNone(saved_zones_frame(frame,[])); self.assertFalse(path.exists())

    def test_streamlit_width_replacement(self):
        text = (Path(__file__).resolve().parents[1]/'pages/zone_editor.py').read_text()
        self.assertIn("width='stretch'",text)
        self.assertNotIn('use_column_width',text)
