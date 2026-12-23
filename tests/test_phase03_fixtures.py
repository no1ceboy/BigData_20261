"""Checks the synthetic acceptance oracle; does not test a production adapter."""
import json
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

FIXTURES = Path(__file__).parent / 'fixtures' / 'portal_v1'


class PreparationFixtureTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cases = json.loads((FIXTURES / 'cases.json').read_text(encoding='utf-8'))
        cls.expected = json.loads((FIXTURES / 'expected.json').read_text(encoding='utf-8'))
        cls.by_name = {c['case']: c['raw'] for c in cls.cases}

    def test_identity_duplicate_and_conflict_counts(self):
        keys = [(c['raw']['detector_id'], datetime.fromisoformat(c['raw']['starttime']),
                 c['raw']['resolution']) for c in self.cases]
        payloads = [json.dumps(c['raw'], sort_keys=True) for c in self.cases]
        self.assertEqual(len(keys), self.expected['raw_rows'])
        self.assertEqual(len(set(keys)), self.expected['unique_logical_events'])
        self.assertEqual(len(set(payloads)), self.expected['unique_revisions'])
        self.assertEqual(self.by_name['lane_a'], self.by_name['exact_duplicate'])
        self.assertNotEqual(self.by_name['conflict_original']['speed'],
                            self.by_name['conflict_correction']['speed'])

    def test_dst_distinct_instants(self):
        instants = [datetime.fromisoformat(self.by_name[n]['starttime']).astimezone(timezone.utc)
                    for n in ('dst_first_hour', 'dst_second_hour')]
        self.assertEqual(instants[1] - instants[0], timedelta(hours=1))
        self.assertEqual([d.isoformat().replace('+00:00', 'Z') for d in instants], self.expected['dst_utc'])

    def test_manual_means_and_missing_grid(self):
        self.assertEqual((self.by_name['lane_a']['speed'] + self.by_name['lane_b']['speed']) / 2,
                         self.expected['station_windows'][0]['mean_speed_mph'])
        self.assertEqual(self.expected['station_windows'][2]['coverage'], 1 / 2)
        grid = self.expected['missing_grid']
        start, end = map(datetime.fromisoformat, (grid['start_utc'], grid['end_exclusive_utc']))
        slots = {start + timedelta(minutes=5 * i) for i in range(int((end-start).total_seconds()/300))}
        received = {datetime.fromisoformat(c['raw']['starttime']) for c in self.cases
                    if c['raw']['detector_id'] == 9002}
        self.assertEqual(len(slots), grid['expected_slots'])
        self.assertEqual(len(slots & received), grid['received_slots'])
        self.assertEqual(sorted(d.isoformat().replace('+00:00', 'Z') for d in slots-received),
                         grid['missing_instants'])

    def test_namespace_and_synthetic_provenance(self):
        metadata = json.loads((FIXTURES / 'metadata.json').read_text(encoding='utf-8'))
        membership = {r['detector_key']: r['station_key'] for r in metadata['detectors']}
        self.assertNotEqual(membership['portal:detector:9001'], membership['portal:detector:9003'])
        self.assertTrue(all(c['synthetic'] for c in self.cases))
        self.assertTrue(metadata['synthetic'])
        self.assertEqual(len(self.by_name), len(self.cases))


if __name__ == '__main__':
    unittest.main()
