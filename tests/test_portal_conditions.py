import unittest
from datetime import datetime, timedelta, timezone

from freewaypulse.analytics.portal_conditions import detector_state, station_window, episodes, recurrence


def row(key, speed, occupancy=None):
    return {'detector_key': key, 'usable_speed_mph': speed, 'usable_occupancy_pct': occupancy}


class PortalConditionsTest(unittest.TestCase):
    def test_detector_boundaries_and_missing(self):
        self.assertEqual([detector_state(x) for x in (0,20,40,55,120,None)],
                         ['SEVERE','CONGESTED','MODERATE','FREE','FREE',None])
        with self.assertRaises(ValueError): detector_state(121)

    def test_station_coverage_and_separate_occupancy(self):
        both = station_window([row('a',20,10), row('b',60,30)], {'a','b'})
        self.assertEqual((both['mean_speed_mph'], both['coverage'], both['traffic_state']), (40,1,'MODERATE'))
        self.assertEqual(both['mean_occupancy_pct'], 20)
        one = station_window([row('a',20,None)], {'a','b'})
        self.assertEqual((one['coverage'], one['traffic_state']), (0.5,'CONGESTED'))
        empty = station_window([], {'a','b'})
        self.assertEqual(empty['coverage'], 0)
        self.assertIsNone(empty['mean_speed_mph'])
        self.assertIsNone(empty['traffic_state'])
        self.assertIsNone(station_window([row('a',20)], None)['traffic_state'])
        self.assertIsNone(station_window([row('a',20)], {'a','b','c'})['traffic_state'])

    def test_reject_ambiguous_and_bad_input(self):
        with self.assertRaises(ValueError): station_window([row('a',20),row('a',20)], {'a'})
        with self.assertRaises(ValueError): station_window([row('ramp:a',20)], {'freeway:a'})
        with self.assertRaises(ValueError): station_window([row('a',121)], {'a'})

    def test_episodes_break_on_missing_gap_and_unknown(self):
        start = datetime(2026,11,1,8,tzinfo=timezone.utc)
        def tick(i, speed, state='CONGESTED'):
            return {'entity_key':'freeway:a','window_start_utc':start+timedelta(minutes=5*i), 'mean_speed_mph':speed,'traffic_state':state}
        values = [tick(0,10),tick(1,20),tick(2,39),tick(3,None,None),tick(4,10),tick(5,10),tick(7,10),tick(8,10),tick(9,10)]
        found = episodes(values, as_of=start+timedelta(minutes=50))
        self.assertEqual([(x['duration_seconds'],x['ongoing']) for x in found], [(900,False),(900,True)])
        self.assertEqual(found[0]['end_utc'],start+timedelta(minutes=15))
        self.assertIsNone(episodes(values)[-1]['ongoing'])
        self.assertEqual(episodes([tick(0,10),tick(1,10),tick(2,10,None)]), [])

    def test_recurrence_minimum_and_dst_offsets(self):
        start = datetime(2026,9,7,15,tzinfo=timezone.utc)
        rows = [{'entity_key':'a','window_start_utc':start+timedelta(weeks=i),
                 'mean_speed_mph':20 if i<2 else 50,'traffic_state':'CONGESTED' if i<2 else 'MODERATE'} for i in range(5)]
        result = recurrence(rows)[0]
        self.assertEqual((result['eligible_days'],result['congested_days'],result['rate']), (5,2,0.4))
        self.assertIsNone(recurrence(rows[:4])[0]['rate'])
        fall = [{'entity_key':'a','window_start_utc':datetime(2026,11,1,h,0,tzinfo=timezone.utc),
                 'mean_speed_mph':20,'traffic_state':'CONGESTED'} for h in (8,9)]
        self.assertEqual({r['utc_offset_minutes'] for r in recurrence(fall,1)}, {-420,-480})


if __name__ == '__main__':
    unittest.main()
