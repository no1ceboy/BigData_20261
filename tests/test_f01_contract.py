"""Executable contract oracle, not production hashing or MongoDB concurrency tests."""
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import unittest


def canonical(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError('duplicate key')
            result[key] = value
        return result

    def invalid(value):
        raise ValueError(value)

    def encode(value):
        if isinstance(value, Decimal):
            if not value:
                return '0'
            text = format(value, 'f')
            return text.rstrip('0').rstrip('.') if '.' in text else text
        if isinstance(value, dict):
            return '{' + ','.join(encode(k)+':'+encode(value[k]) for k in sorted(value)) + '}'
        if isinstance(value, list):
            return '[' + ','.join(map(encode, value)) + ']'
        text = json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False)
        text.encode('utf-8')  # Reject unpaired surrogates.
        return text
    return encode(json.loads(raw, parse_int=Decimal, parse_float=Decimal,
                             parse_constant=invalid, object_pairs_hook=pairs)).encode('utf-8')


class F01ContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixture = json.loads((Path(__file__).parent/'fixtures/portal_v1/f01_identity.json').read_text(encoding='utf-8'))

    def test_canonical_bytes_and_hashes(self):
        for case in self.fixture['vectors']:
            with self.subTest(case=case['name']):
                value = canonical(case['raw'])
                self.assertEqual(value, case['canonical_utf8'].encode())
                self.assertEqual(hashlib.sha256(value).hexdigest(), case['sha256'])

    def test_malformed_and_ambiguous_inputs_rejected(self):
        for raw in self.fixture['reject']:
            with self.subTest(raw=raw), self.assertRaises((ValueError, UnicodeError)):
                canonical(raw)

    def test_unicode_and_arrays_preserve_source_distinctions(self):
        self.assertNotEqual(canonical('{"s":"é"}'), canonical('{"s":"e\\u0301"}'))
        self.assertNotEqual(canonical('[1,2]'), canonical('[2,1]'))
        self.assertEqual(canonical('{"z":1e2,"a":-0}'), b'{"a":0,"z":100}')

    def test_prediction_scopes_and_retry_semantics(self):
        base = 'data|portal:detector:1|2026-11-02T08:10:00Z|900|model|feature'
        keys = [base+'|'+s for s in ['issued', 'evaluation:run-a', 'evaluation:run-b']]
        self.assertEqual(len(set(keys)), 3)
        first = {'prediction_mph': 50, 'generated_at_utc': 'later', 'run_id': 'attempt1'}
        retry = dict(first, generated_at_utc='still later', run_id='attempt2')
        semantic = lambda x: canonical(json.dumps({'prediction_mph': x['prediction_mph']}))
        self.assertEqual(semantic(first), semantic(retry))
        self.assertNotEqual(semantic(first), semantic(dict(retry, prediction_mph=51)))

    def test_publication_order_and_equal_revision_conflict(self):
        for case in self.fixture['publication_cases']:
            stored, incoming = tuple(case['stored']), tuple(case['incoming'])
            result = 'replace' if incoming > stored else 'stale' if incoming < stored else 'equal'
            self.assertEqual(result, case['expected'])
        def publish(stored, incoming):
            if incoming[:2] > stored[:2]:
                return incoming, 'replaced'
            if incoming[:2] < stored[:2]:
                return stored, 'stale'
            return stored, 'retry' if incoming[2] == stored[2] else 'conflict'
        stored = (1, 3, 'hash-a')
        self.assertEqual(publish(stored, (1, 3, 'hash-a')), (stored, 'retry'))
        self.assertEqual(publish(stored, (1, 3, 'hash-b')), (stored, 'conflict'))
        self.assertEqual(publish(stored, (0, 99, 'hash-c')), (stored, 'stale'))
        self.assertEqual(publish(stored, (1, 4, 'tombstone')), ((1, 4, 'tombstone'), 'replaced'))
        # A larger revision cannot make a superseded input generation current.
        current_generation, candidate_generation = 5, 4
        self.assertFalse(candidate_generation >= current_generation)
        pending_generation = 6
        batch_generation = 5
        if pending_generation <= batch_generation:
            pending_generation = None
        self.assertEqual(pending_generation, 6)  # Newer pending work survives older batch publication.

    def test_racing_run_bindings_reuse_winner_and_allow_gaps(self):
        # Explicit abstract interleaving: atomic database operations are implementation tests for P01.
        next_revision = 0
        reservations = []
        for _ in range(3):
            next_revision += 1
            reservations.append(next_revision)
        runs = {}
        winner = runs.setdefault('same-run', reservations[1])
        loser = runs.setdefault('same-run', reservations[0])
        other = runs.setdefault('other-run', reservations[2])
        self.assertEqual((winner, loser, other), (2, 2, 3))
        self.assertNotIn(1, runs.values())
        self.assertEqual(runs['same-run'], 2)


if __name__ == '__main__':
    unittest.main()
