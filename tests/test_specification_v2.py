"""Small independent specification oracles, not Spark/IEM/Mongo runtime tests."""
import hashlib
import json
from pathlib import Path
import re
import unittest

from test_f01_contract import canonical

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = json.loads((ROOT / 'tests/fixtures/portal_v1/ml_weather_v2.json').read_text(encoding='utf-8'))


def weather_context(rows, issuance=0):
    eligible = [r for r in rows if all(r.get(k, -1) <= issuance
                for k in ('observed', 'available', 'arrival', 'decision'))]
    if not eligible:
        return {'id': None, 'temperature_c': None, 'missing': True, 'stale': False}
    row = max(eligible, key=lambda r: r['observed'])
    stale = issuance - row['observed'] > 7200
    return {'id': row['id'], 'temperature_c': None if stale else row['temperature_c'],
            'missing': False, 'stale': stale}


def onset(anchor, preceding, future):
    if anchor is None or anchor < 40:
        return None, 'online_ineligible', None
    if preceding is not None and preceding < 40:
        return None, 'already_congested_at_issuance', None
    if preceding is None or len(future) != 3 or any(v is None for v in future):
        return None, 'incomplete_target', None
    for i, speed in enumerate(future):
        if speed < 40:
            return 1, 'eligible', [i * 300, (i + 1) * 300]
    return 0, 'eligible', None


def features(rows):
    slots = {r['start']: r['speed'] for r in rows}
    window = [slots[t] for t in (-1200, -900, -600) if slots.get(t) is not None]
    mean = sum(window) / len(window) if window else None
    now, lag = slots.get(-600), slots.get(-900)
    return {'speed_now': now, 'speed_lag5': lag, 'speed_lag10': slots.get(-1200),
            'speed_mean_15': mean, 'speed_std_15': (sum((v-mean)**2 for v in window)/len(window))**0.5 if len(window)>=2 else None,
            'coverage_15': len(window)/3, 'speed_delta5': now-lag if now is not None and lag is not None else None}


COMMON = ('prediction_schema_version prediction_objective dataset_version detector_key issuance_time_utc '
          'target_interval_start_utc target_interval_end_utc horizon_seconds model_id feature_version '
          'availability_policy_version feature_snapshot_hash quality_flags prediction_scope evaluation_run_id').split()


def prediction_digest(record):
    objective = record['prediction_objective']
    if objective == 'speed_15m':
        fields, forbidden = ['prediction_mph'], ['onset_probability', 'warning', 'decision_threshold']
    elif objective == 'onset_15m':
        fields, forbidden = ['onset_probability', 'warning', 'decision_threshold'], ['prediction_mph']
        if not 0 <= record['onset_probability'] <= 1 or not 0 <= record['decision_threshold'] <= 1:
            raise ValueError('invalid probability')
        if record['warning'] != (record['onset_probability'] >= record['decision_threshold']):
            raise ValueError('inconsistent warning')
    else:
        raise ValueError('unknown objective')
    if any(key in record for key in forbidden):
        raise ValueError('mixed objectives')
    payload = {key: record[key] for key in COMMON + fields}
    payload['quality_flags'] = sorted(set(payload['quality_flags']))
    return hashlib.sha256(canonical(json.dumps(payload))).hexdigest()


class SpecificationV2Test(unittest.TestCase):
    def test_weather_asof_excludes_future_publication_arrival_and_decision(self):
        for rows in (FIXTURE['weather_rows'], list(reversed(FIXTURE['weather_rows']))):
            self.assertEqual(weather_context(rows)['id'], FIXTURE['expected_weather_id'])

    def test_weather_missing_stale_boundary_and_traffic_row_preservation(self):
        old = FIXTURE['weather_rows'][0]
        self.assertFalse(weather_context([old])['stale'])  # age exactly 120 minutes
        stale = weather_context([old], issuance=1)
        self.assertTrue(stale['stale'])
        self.assertIsNone(stale['temperature_c'])
        traffic = [{'detector': 'mapped'}, {'detector': 'unmapped'}]
        joined = [dict(r, weather=weather_context([old] if r['detector']=='mapped' else [])) for r in traffic]
        self.assertEqual(len(joined), 2)
        self.assertTrue(joined[1]['weather']['missing'])

    def test_weather_units_trace_and_missing(self):
        u = FIXTURE['weather_units']
        self.assertAlmostEqual((u['tmpf']-32)*5/9, u['expected_c'])
        self.assertAlmostEqual(u['sknt']*0.5144444444, u['expected_mps'])
        self.assertAlmostEqual(u['vsby']*1609.344, u['expected_m'])
        self.assertAlmostEqual(u['p01i']*25.4, u['expected_mm'])
        def precip(raw):
            if raw in ('M', '', 'null'):
                return None, False
            if raw == '0.0001':
                return None, True
            return float(raw)*25.4, False
        self.assertEqual(precip('0.0001'), (None, True))
        self.assertEqual(precip('M'), (None, False))
        self.assertEqual(precip('0'), (0.0, False))

    def test_onset_known_labels_and_unknown_targets(self):
        for case in FIXTURE['onset_cases']:
            with self.subTest(case=case['name']):
                self.assertEqual(onset(case['anchor'], case['preceding'], case['future']),
                                 (case['label'], case['status'], case['lead_bounds_seconds']))

    def test_exact_grid_features_preserve_gaps(self):
        self.assertEqual(features(FIXTURE['traffic_slots']), FIXTURE['expected_features'])
        self.assertEqual(features([])['coverage_15'], 0)
        self.assertIsNone(features([])['speed_mean_15'])

    def test_asof_fixture_schedule_matches_frozen_batch_snapshot(self):
        rows = [dict(r, available=r['start']+600, arrival=r['start']+600) for r in FIXTURE['traffic_slots']]
        rows += [{'start': -300, 'speed': 99, 'available': 300, 'arrival': 300}]
        batch = [r for r in rows if r['available'] <= 0 and r['arrival'] <= 0]
        buffered = []
        for row in sorted(rows, key=lambda r: r['arrival']):
            if row['arrival'] <= 0 and row['available'] <= 0:
                buffered.append(row)
        self.assertEqual(features(batch), features(buffered))
        self.assertEqual(features(batch), FIXTURE['expected_features'])
        # This checks the schedule oracle, not actual Spark batch/stream implementation parity.

    def test_objective_bounds_and_label_availability_split_purge(self):
        issuance = 0
        self.assertEqual((issuance+900, issuance+1200), (900, 1200))
        self.assertEqual((issuance, issuance+900), (0, 900))
        def fit_allowed(target_end, split_end, label_available, next_issuance):
            return target_end <= split_end and label_available <= next_issuance
        self.assertFalse(fit_allowed(1200, 1200, 1500, 1200))
        self.assertTrue(fit_allowed(1200, 1200, 1500, 1500))
        self.assertFalse(fit_allowed(1500, 1200, 1800, 1800))

    def test_training_history_excludes_own_future_and_validation_labels(self):
        rows = [{'available': -300, 'value': 40, 'split': 'train'},
                {'available': 1200, 'value': 99, 'split': 'train'},
                {'available': -100, 'value': 88, 'split': 'validation'}]
        history = [r['value'] for r in rows if r['split']=='train' and r['available']<0]
        self.assertEqual(sum(history)/len(history), 40)

    def test_prediction_v2_semantic_identity_and_rerun(self):
        p = FIXTURE['prediction']
        digest = prediction_digest(p)
        self.assertEqual(digest, prediction_digest(dict(p, generated_at_utc='later', run_id='retry')))
        self.assertNotEqual(digest, prediction_digest(dict(p, onset_probability=0.8)))
        self.assertNotEqual(digest, prediction_digest(dict(p, prediction_scope='evaluation:run2', evaluation_run_id='run2')))
        self.assertNotEqual(digest, prediction_digest(dict(p, prediction_schema_version=3)))
        with self.assertRaises(ValueError):
            prediction_digest(dict(p, prediction_mph=60))
        with self.assertRaises(ValueError):
            prediction_digest(dict(p, onset_probability=1.5))
        with self.assertRaises(ValueError):
            prediction_digest(dict(p, warning=False))

    def test_all_task_briefs_have_thirteen_concrete_sections(self):
        expected = ['Objective','Owner','Prerequisites and dependencies','Required inputs','Implementation procedure',
                    'Processing rules and technical decisions','Expected outputs','Execution instructions',
                    'Tests and expected results','Acceptance criteria','Evidence and deliverables',
                    'Downstream handoff','Failure handling and unresolved conditions']
        tasks = list((ROOT/'docs/tasks').glob('[A-Z][0-9][0-9].md'))
        self.assertEqual(len(tasks), 27)
        for path in tasks:
            text = path.read_text(encoding='utf-8')
            self.assertEqual(re.findall(r'^## \d+\. (.+)$', text, re.M), expected, path.name)
            for section in re.split(r'^## \d+\. .+$', text, flags=re.M)[1:]:
                self.assertGreater(len(section.strip()), 25, path.name)
            self.assertIn('implementation-handoff.md', text)

    def test_current_rubric_has_owner_check_evidence_and_eleven_lessons(self):
        text = (ROOT/'docs/requirements-coverage.md').read_text(encoding='utf-8')
        rows = [r for r in text.splitlines() if r.startswith('| ') and '|' in r]
        requirements = rows[1:]
        for term in ('Lambda','Kafka','HDFS','NoSQL','Kubernetes','Pivot','Custom aggregation','Custom UDF',
                     'Broadcast','Sort-merge','Multiple-join','Partition pruning','Bucketing','Caching',
                     'execution plans','output modes','Watermark','State management','Exactly-once','MLlib',
                     'GraphFrames','Statistical','Time-series'):
            self.assertTrue(any(term.lower() in row.lower() for row in requirements), term)
        self.assertEqual(len(re.findall(r'^\| \d+\. ',text,re.M)), 11)
        self.assertIn('Acceptance dependencies: D01,D02,S02.', (ROOT/'docs/tasks/A02.md').read_text(encoding='utf-8'))


if __name__ == '__main__':
    unittest.main()
