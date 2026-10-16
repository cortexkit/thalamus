import copy
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from g8 import Violation
from g8_record import force_retry, retry_scenarios, undispatched_completion
from replay import load_inventory


class RetryScenarioSelectionTests(unittest.TestCase):
    def test_corpus_selects_plain_and_truncated_prefix_retries(self):
        requests = next(iter(load_inventory(Path(__file__).parent / 'g8/synthetic').values()))
        scenarios = retry_scenarios(requests)
        self.assertEqual([kind for kind, _, _ in scenarios], ['plain', 'after_truncated_step'])
        seed = json.loads(requests[0]['body'].read_bytes())
        self.assertEqual(scenarios[0], ('plain', seed, None))
        _, extended, prefix = scenarios[1]
        self.assertEqual(prefix, seed)
        self.assertEqual(extended['messages'][:-1], prefix['messages'])
        self.assertEqual(extended['messages'][-1]['role'], 'user')
        self.assertIn('{{G8_PROJECT}}', json.dumps(extended))
        self.assertEqual(len(requests), 8)


class RetryDriverAssertionsTests(unittest.TestCase):
    def test_only_new_undispatched_completion_is_excluded_from_capture_matching(self):
        old = {'lineage_id': 'L', 'request_id': 'already-forwarded'}
        lost = {'lineage_id': 'L', 'request_id': 'refused-before-dispatch'}
        self.assertEqual(undispatched_completion([old], [old, lost]), ('L', 'refused-before-dispatch'))
        with self.assertRaises(Violation):
            undispatched_completion([old], [old])

    def exercise(self, change=None):
        params = {'session': 'provider', 'lineage_id': 'lineage', 'subject_mid': 'tail',
                  'served_through_ordinal': 0, 'unserved_subjects': []}
        answer = list(b'{"answer":"pass"}')
        lost = {'method': 'transform.hook', 'sequence': 2, 'params': params,
                'params_bytes': list(json.dumps(params).encode()), 'request_id': 'r',
                'lineage_id': 'lineage', 'error_code': 'replay_hook_crash', 'answer_bytes': answer}
        rows = [{'sequence': 1, 'method': 'compaction.setup'}]
        store = {'records': {('lineage', 'tail'): {'answer': None}}, 'contexts': {'lineage': {}}}
        calls = []

        def send(body, lost=False):
            calls.append((body, lost))
            if lost:
                rows.append(copy.deepcopy(lost_row))
            elif body == 'prefix':
                rows.append({'method': 'compaction.step', 'sequence': 3,
                             'params': {'lineage_id': 'lineage'}})
                if change == 'fork':
                    store['contexts']['fork'] = {}
                if change == 'setup':
                    rows.append({'method': 'compaction.setup', 'sequence': 4})
            else:
                resend = copy.deepcopy(lost_row)
                resend.update(sequence=5, error_code=None)
                if change in ('served_through_ordinal', 'unserved_subjects'):
                    resend['params'][change] = 1 if change == 'served_through_ordinal' else ['changed']
                    resend['params_bytes'] = list(json.dumps(resend['params']).encode())
                if change == 'answer':
                    resend['answer_bytes'] = list(b'{"answer":"ops","ops":[]}')
                rows.append(resend)
                store['records'][('lineage', 'tail')]['answer'] = {'wire': list(b'[{"answer":"pass"}]')}

        lost_row = lost
        with patch('g8_record.json_lines', side_effect=lambda _: copy.deepcopy(rows)), \
                patch('g8_record.read_store', side_effect=lambda _: copy.deepcopy(store)):
            force_retry(Path('/private'), send, 'full', 'prefix')
        self.assertEqual(calls, [('full', True), ('prefix', False), ('full', False)])

    def test_truncated_request_stays_on_lineage_and_resend_commits(self):
        self.exercise()

    def test_truncated_request_cannot_fork_or_setup(self):
        for change in ('fork', 'setup'):
            with self.subTest(change=change), self.assertRaises(Violation):
                self.exercise(change)

    def test_resend_cannot_change_watermark_unserved_subjects_or_answer(self):
        for change in ('served_through_ordinal', 'unserved_subjects', 'answer'):
            with self.subTest(change=change), self.assertRaises(Violation):
                self.exercise(change)
