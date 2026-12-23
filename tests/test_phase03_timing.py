"""Independent arithmetic checks for the preparation oracle, not pipeline tests."""
import json
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path


def instant(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00'))


class ForecastTimingSpecificationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = json.loads((Path(__file__).parent / 'fixtures/portal_v1/forecast_timeline.json').read_text())

    def test_complete_interval_and_arrival_required(self):
        for case in self.data['issuances']:
            issued = instant(case['issuance'])
            usable = [m for m in self.data['measurements']
                      if instant(m['start']) + timedelta(minutes=10) <= issued
                      and instant(m['arrival']) <= issued]
            self.assertEqual([m['start'] for m in usable], case['expected_usable_starts'])
            anchor = issued - timedelta(minutes=10)
            self.assertEqual(anchor, instant(case['anchor']))
            exact = next((m['speed'] for m in usable if instant(m['start']) == anchor), None)
            self.assertEqual(exact, case['persistence'])

    def test_target_horizon_and_missing_slot(self):
        for case in self.data['issuances']:
            issued = instant(case['issuance'])
            target = instant(case['target_start'])
            self.assertEqual(target-issued, timedelta(seconds=900))
            self.assertEqual(instant(case['target_end'])-target, timedelta(seconds=300))
            exact = next((m['speed'] for m in self.data['measurements']
                          if instant(m['start']) == target), None)
            self.assertEqual(exact, case['target'])
        self.assertIsNone(self.data['issuances'][1]['target'])

    def test_split_contains_whole_interval_and_label_availability(self):
        for case in self.data['split_boundary_cases']:
            issued = instant(case['issuance'])
            end = issued + timedelta(minutes=20)
            fits = issued >= instant(case['split_start']) and end <= instant(case['split_end'])
            self.assertEqual(fits, case['interval_fits'])
            self.assertEqual(end + timedelta(minutes=5) <= instant(case['split_end']),
                             case['label_available_by_boundary'])

    def test_future_revision_cannot_change_issued_prediction(self):
        case = self.data['revision_example']
        self.assertGreater(instant(case['revision_known_at']), instant(case['issuance']))
        as_of_speed = (case['revision_speed'] if instant(case['revision_known_at']) <= instant(case['issuance'])
                       else case['original_speed'])
        self.assertEqual(as_of_speed, case['expected_issued_persistence'])
        self.assertNotEqual(as_of_speed, case['revision_speed'])

    def test_dst_split_instants(self):
        for case in self.data['dst_boundaries']:
            self.assertEqual(instant(case['local']).astimezone(timezone.utc), instant(case['utc']))


if __name__ == '__main__':
    unittest.main()
