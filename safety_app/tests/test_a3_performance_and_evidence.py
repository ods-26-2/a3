"""New regressions: no broker, no external sockets, no mutable deployment data."""
import json
import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, MagicMock, patch
from uuid import uuid4

from services.offset_batch import OffsetBatch
from services.clip_catalog import ClipCatalog, validate_clip
from services.kafka_engine import A3KafkaEngine
from services.clips import probe_media
from services.zones import delete_all_zones, load_zones, _write_zones


def partition(topic, number, offset):
    return SimpleNamespace(topic=topic, partition=number, offset=offset, error=None)


def message(topic, part, offset, body=None):
    return SimpleNamespace(topic=lambda: topic, partition=lambda: part, offset=lambda: offset,
                           value=lambda: json.dumps(body or {}).encode())


def clip(event=None, expired=False):
    now = datetime.now(timezone.utc)
    return {'clip_id': str(uuid4()), 'event_id': event or str(uuid4()), 'media_type': 'CLIP',
            'media_uri': 's4://clips/example.mp4', 'start_at': (now-timedelta(seconds=10)).isoformat(),
            'end_at': now.isoformat(), 'expires_at': (now+timedelta(days=-1 if expired else 1)).isoformat(),
            'hash_sha256': 'a'*64, 'points_of_interest': []}


class OffsetBatchTests(unittest.TestCase):
    def setUp(self):
        self.consumer = Mock()
        self.consumer.commit.side_effect = lambda offsets, asynchronous: offsets
        self.now = 0
        self.batch = OffsetBatch(self.consumer, partition, size=128, interval=0.5, clock=lambda: self.now)

    def test_load_3325_messages_commits_26_batches(self):
        for i in range(3325):
            self.batch.processed(message('ods.s2.entity', 0, i))
            self.batch.flush()
        self.batch.flush(force=True)
        self.assertEqual(self.consumer.commit.call_count, 26)
        self.assertEqual(self.consumer.commit.call_args.kwargs['offsets'][0].offset, 3325)
        self.assertFalse(self.batch.pending)

    def test_each_partition_uses_its_own_offset(self):
        self.batch.processed(message('ods.s2.event', 0, 7))
        self.batch.processed(message('ods.s2.entity', 1, 99))
        self.now = 0.6
        self.batch.flush()
        offsets = {(p.topic, p.partition):p.offset for p in self.consumer.commit.call_args.kwargs['offsets']}
        self.assertEqual(offsets, {('ods.s2.event',0):8, ('ods.s2.entity',1):100})

    def test_failed_processing_never_enters_batch(self):
        with tempfile.TemporaryDirectory() as tmp:
            engine = A3KafkaEngine(history_path=Path(tmp)/'history.sqlite')
            engine.process_message = Mock(side_effect=OSError('disk failed'))
            with self.assertRaises(OSError):
                engine._process_record(self.consumer, message('ods.s2.event',0,5), self.batch)
            self.assertFalse(self.batch.pending)
            self.consumer.commit.assert_not_called()

    def test_revoke_commits_only_owned_partitions(self):
        self.batch.processed(message('events',0,2)); self.batch.processed(message('events',1,9))
        self.batch.revoke(self.consumer,[partition('events',0,0)])
        self.assertEqual(self.consumer.commit.call_args.kwargs['offsets'][0].offset,3)
        self.assertEqual(self.batch.pending,{('events',1):10})

    def test_lost_partition_is_not_committed(self):
        self.batch.processed(message('events',0,2)); self.batch.lost(self.consumer,[partition('events',0,0)])
        self.batch.flush(force=True)
        self.consumer.commit.assert_not_called()

    def test_failed_commit_preserves_pending_for_replay(self):
        self.batch.processed(message('events',0,4))
        self.consumer.commit.side_effect = OSError('broker')
        with self.assertRaises(OSError): self.batch.flush(force=True)
        self.assertEqual(self.batch.pending,{('events',0):5})

    def test_failed_partition_commit_detected(self):
        self.batch.processed(message('events',0,4))
        self.consumer.commit.side_effect = None
        self.consumer.commit.return_value = [SimpleNamespace(error='rejected')]
        with self.assertRaises(RuntimeError): self.batch.flush(force=True)
        self.assertEqual(self.batch.pending,{('events',0):5})


class ClipCatalogTests(unittest.TestCase):
    def test_persistent_and_deduplicated(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'clips.sqlite'; c = clip()
            store = ClipCatalog(path)
            env = {'schema':'ods.s4.clip','producer':'S4','message_type':'event','source_id':'VER6','payload':c}
            with patch.dict(os.environ,{'A3_SOURCE_ID':'VER6'}):
                self.assertTrue(store.record_event(env)); self.assertTrue(store.record_event(env))
                self.assertFalse(store.record_event({**env,'producer':'S2'}))
                self.assertFalse(store.record_event({**env,'source_id':'OTHER'}))
            self.assertEqual(ClipCatalog(path).for_event(c['event_id']),[c])

    def test_query_empty_removes_stale_projection_and_wrong_event_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = ClipCatalog(Path(tmp)/'clips.sqlite'); c = clip()
            store.save(c)
            with self.assertRaises(ValueError): store.replace_event(c['event_id'],[clip()])
            self.assertEqual(store.for_event(c['event_id']),[c])
            self.assertEqual(store.replace_event(c['event_id'],[]),[])
            self.assertEqual(store.for_event(c['event_id']),[])

    def test_expired_and_malformed_clips_not_available(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = ClipCatalog(Path(tmp)/'clips.sqlite'); c = clip(expired=True)
            self.assertFalse(store.save(c)); self.assertEqual(store.for_event(c['event_id']),[])
            for wrong in ({'start_at':3},{'hash_sha256':'x'},{'event_id':None},{'clip_id':'bad'}):
                with self.assertRaises(ValueError): validate_clip({**clip(),**wrong})

    def test_catalog_failure_does_not_stop_violation_engine(self):
        with tempfile.TemporaryDirectory() as tmp, patch('services.kafka_engine.ClipCatalog',side_effect=OSError('catalog failed')):
            engine = A3KafkaEngine(history_path=Path(tmp)/'events.sqlite')
            self.assertIsNone(engine.clips)
            self.assertIsNone(engine._s4_projection)
            self.assertTrue(Path(engine.history.path).exists())

    def test_probe_uses_http_route_and_range_not_capture_command(self):
        response=Mock(); response.status=206; response.headers={'Content-Type':'video/mp4'}; response.read.return_value=b'x'
        opener=MagicMock(); opener.open.return_value.__enter__.return_value=response
        c=clip()
        with patch('urllib.request.build_opener',return_value=opener):
            self.assertEqual(probe_media(c,'http://s4.example:18084'),(206,'video/mp4'))
        req=opener.open.call_args.args[0]
        self.assertEqual(req.full_url,f'http://s4.example:18084/api/v1/clips/{c["clip_id"]}/media')
        self.assertEqual(req.get_header('Range'),'bytes=0-0')
        response.read.assert_called_once_with(1)

    def test_bulk_delete_preserves_artifacts_and_detects_stale_state(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ,{'A3_ZONES_PATH':str(Path(tmp)/'zones.json')}):
            z={'zone_id':'a3-1','name':'Local','type':'SAFE','points':[{'x':0.0,'y':0.0},{'x':0.5,'y':0.0},{'x':0.0,'y':0.5}]}
            _write_zones([z]); actual=load_zones()
            marker=Path(tmp)/'zones-a3-9.json'; marker.write_text('immutable')
            with self.assertRaises(ValueError): delete_all_zones([])
            delete_all_zones(actual)
            self.assertEqual(load_zones(),[]); self.assertEqual(marker.read_text(),'immutable')
