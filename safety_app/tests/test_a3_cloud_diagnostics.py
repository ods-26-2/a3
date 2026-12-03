"""Offline regression tests for read-only S1/S2 diagnostics and initial matrix."""
import os
import sys
import tempfile
import unittest
from concurrent.futures import Future
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import Mock, patch

from services.cloud_diagnostics import configured_groups, group_checks, group_row, output_checks
from services.live_configuration import initial_risk_draft, load_live_risk_policy
from services.risk_policy import default_policy, save_policy
from services.diagnostics import preflight


def future(value=None, error=None):
    f = Future()
    if error:
        f.set_exception(error)
    else:
        f.set_result(value)
    return f


def description(state, *topics):
    return NS(state=NS(name=state), members=[NS(assignment=NS(topic_partitions=[NS(topic=t) for t in topics]))] if topics else [])


class CloudDiagnosticsTests(unittest.TestCase):
    def test_defaults_and_override(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(configured_groups(), {'S1': 'S1-zonas-a3', 'S2': 'ods-s2-consumer'})
        with patch.dict(os.environ, {'A3_S2_KAFKA_GROUP_ID': 's2-real'}, clear=True):
            self.assertEqual(configured_groups()['S2'], 's2-real')

    def test_stable_expected_assignment_and_empty_group(self):
        admin = Mock()
        admin.describe_consumer_groups.return_value = {
            'S1-zonas-a3': future(description('STABLE', 'ods.i2.tracks')),
            'ods-s2-consumer': future(description('EMPTY'))}
        with patch.dict(os.environ, {}, clear=True):
            rows = group_checks('fake', factory=lambda _: admin)
        self.assertEqual([r['Estado'] for r in rows], ['Online (Kafka)', 'Sem consumidor ativo'])
        self.assertIn('VER6 não comprovado', rows[0]['Detalhe'])
        admin.describe_consumer_groups.assert_called_once_with(['S1-zonas-a3', 'ods-s2-consumer'], request_timeout=5)
        self.assertEqual(len(admin.method_calls), 1)

    def test_acl_and_missing_group_not_offline(self):
        admin = Mock()
        admin.describe_consumer_groups.return_value = {
            'S1-zonas-a3': future(error=RuntimeError('GROUP_AUTHORIZATION_FAILED')),
            'ods-s2-consumer': future(error=RuntimeError('GROUP_ID_NOT_FOUND'))}
        with patch.dict(os.environ, {}, clear=True):
            rows = group_checks('fake', factory=lambda _: admin)
        self.assertTrue(all(r['Estado'] == 'Não confirmado' for r in rows))
        self.assertIn('GROUP_AUTHORIZATION_FAILED', rows[0]['Detalhe'])

    def test_rebalance_and_wrong_assignment(self):
        self.assertEqual(group_row('S1', 'g', description('PREPARING_REBALANCE', 'ods.i2.tracks'))['Estado'], 'Conectado (transição)')
        self.assertEqual(group_row('S2', 'g', description('STABLE', 'unrelated'))['Estado'], 'Não confirmado')

    def test_duplicate_ids_are_not_queried(self):
        factory = Mock()
        with patch.dict(os.environ, {'A3_S1_KAFKA_GROUP_ID': 'same', 'A3_S2_KAFKA_GROUP_ID': 'same'}, clear=True):
            rows = group_checks('fake', factory=factory)
        factory.assert_not_called()
        self.assertTrue(all(r['Estado'] == 'Não confirmado' for r in rows))

    def test_offset_activity_does_not_claim_ver6_or_offline(self):
        topics = {'ods.s1.position', 'ods.s2.event'}
        admin = Mock()
        admin.list_topics.return_value = NS(topics={t: NS(error=None, partitions={0: NS(error=None)}) for t in topics})
        class Partition:
            def __init__(self, topic, partition):
                self.topic, self.partition = topic, partition
        with patch.dict(sys.modules, {'confluent_kafka': NS(TopicPartition=Partition)}), \
                patch('services.cloud_diagnostics._end_offsets', side_effect=[{('ods.s1.position', 0): 10, ('ods.s2.event', 0): 5}, {('ods.s1.position', 0): 12, ('ods.s2.event', 0): 5}]):
            rows = output_checks('fake', topics, factory=lambda _: admin, interval=0)
        self.assertEqual([r['Estado'] for r in rows], ['Atividade observada', 'Sem atividade observada'])
        self.assertIn('ods.s1.position: +2', rows[0]['Detalhe'])
        self.assertIn('não identifica produtor', rows[0]['Detalhe'])
        self.assertIn('não implica offline', rows[1]['Detalhe'])

    def test_no_visible_outputs_skips_admin(self):
        factory = Mock()
        rows = output_checks('fake', set(), factory=factory)
        factory.assert_not_called()
        self.assertTrue(all(r['Estado'] == 'Não confirmado' for r in rows))

    def test_preflight_uses_real_cloud_checks_without_simulation(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {'A3_RISK_POLICY_PATH': str(Path(tmp) / 'risk.json')}, clear=True), \
                patch('services.diagnostics.metadata', return_value={'ods.s1.position', 'ods.s2.event'}), \
                patch('services.diagnostics.group_checks', return_value=[{'Componente': 'S1', 'Estado': 'Online (Kafka)'}]) as group, \
                patch('services.diagnostics.output_checks', return_value=[{'Componente': 'S2', 'Estado': 'Atividade observada'}]) as output, \
                patch('services.diagnostics.request_reply') as rpc, patch('services.diagnostics.get_http', side_effect=OSError('offline')), \
                patch('services.diagnostics.reference_frame', return_value=None):
            rows, _ = preflight('fake')
        group.assert_called_once_with('fake')
        output.assert_called_once_with('fake', {'ods.s1.position', 'ods.s2.event'})
        rpc.assert_not_called()
        self.assertTrue(any(r.get('Operação') == 'Matriz de decisão' and r['Estado'] == 'Aguardando confirmação' for r in rows))
        self.assertFalse(any(r['Componente'] in ('S1', 'S2') and r.get('Operação') == 'Estado remoto' for r in rows))


class InitialMatrixTests(unittest.TestCase):
    def test_prefill_is_reference_not_active(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {'A3_RISK_POLICY_PATH': str(Path(tmp) / 'risk.json')}, clear=True):
            draft = initial_risk_draft()
            self.assertEqual(draft['rules'], default_policy()['rules'])
            self.assertEqual(len(draft['rules']), 25)
            self.assertEqual(draft['zones'], {})
            self.assertFalse(Path(os.environ['A3_RISK_POLICY_PATH']).exists())
            with self.assertRaises(ValueError):
                load_live_risk_policy()
            # Operator can save rules independently of zone registration.
            save_policy(draft)
            self.assertEqual(load_live_risk_policy(), draft)

    def test_saved_policy_is_not_overwritten(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {'A3_RISK_POLICY_PATH': str(Path(tmp) / 'risk.json')}, clear=True):
            policy = initial_risk_draft()
            policy['version'] = 'a3-custom-1'
            policy['rules'][0]['grade'] = 1
            policy['rules'][0]['action'] = 'REGISTER'
            save_policy(policy)
            before = Path(os.environ['A3_RISK_POLICY_PATH']).read_bytes()
            initial_risk_draft()
            self.assertEqual(load_live_risk_policy(), policy)
            self.assertEqual(Path(os.environ['A3_RISK_POLICY_PATH']).read_bytes(), before)


if __name__ == '__main__':
    unittest.main()
