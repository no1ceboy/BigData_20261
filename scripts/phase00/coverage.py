import json,gzip,pathlib,collections,datetime
import pandas as pd,numpy as np
from zoneinfo import ZoneInfo
R=pathlib.Path(__file__).resolve().parents[2]; P=R/'data/portal-i205n-2026-11'; O=R/'reports/phase00/results'; chunks=[]
for f in sorted(P.glob('2026-11-*.json.gz')):
 with gzip.open(f,'rt') as h: chunks.extend(json.load(h))
d=pd.DataFrame(chunks);d['t']=pd.to_datetime(d.starttime,utc=True); d['local']=d.t.dt.tz_convert('America/Los_Angeles');md={x['detectorid']:x for x in json.load(open(P/'detectors.json'))}; expected=pd.date_range('2026-11-01','2026-12-01',tz='America/Los_Angeles',freq='5min',inclusive='left').tz_convert('UTC'); grid=[]; allruns=[]
for did,g in d.groupby('detector_id'):
 info=md[did]; spec=info.get('active_dates'); spec=json.loads(spec) if isinstance(spec,str) else spec or {}; low=spec.get('lower'); upper=spec.get('upper'); local=expected.tz_convert('America/Los_Angeles'); mask=np.ones(len(expected),dtype=bool)
 if low:mask &= np.array(local.date>=datetime.date.fromisoformat(low[:10]))
 if upper:mask &= np.array(local.date<datetime.date.fromisoformat(upper[:10]))
 active=expected[mask]; present=pd.Index(g.t.unique()); missing=active.difference(present); unverified=not bool(low); grid.append({'detector_id':int(did),'station_id':int(info['stationid']),'metadata_lower':low,'metadata_upper':upper,'expected_active_slots':len(active),'observed_in_active':len(active.intersection(present)),'missing_expected_slots':len(missing),'coverage_pct':100*len(active.intersection(present))/len(active) if len(active) else None,'lower_bound_unknown':unverified});
 if len(missing):
  diffs=missing.to_series().diff().dt.total_seconds().div(300).fillna(2).ne(1).cumsum()
  for _,seg in pd.Series(missing,index=missing).groupby(diffs):allruns.append({'detector_id':int(did),'start_utc':seg.iloc[0].isoformat(),'end_utc':seg.iloc[-1].isoformat(),'duration_minutes':len(seg)*5,'slots':len(seg)})
coverage=pd.DataFrame(grid);coverage.to_csv(O/'active-coverage-by-detector.csv',index=False);runs=pd.DataFrame(allruns).sort_values('duration_minutes',ascending=False);runs.to_csv(O/'missing-runs.csv',index=False)
d['hour']=d.local.dt.hour;d['date']=d.local.dt.strftime('%Y-%m-%d');hour=d.groupby(['detector_id','hour']).size().rename('observed_rows');hour.to_csv(O/'observed-by-detector-hour.csv');day=d.groupby(['stationid' if 'stationid' in d.columns else 'detector_id','date']).size();
print('metadata_active_expected',int(coverage.expected_active_slots.sum()),'observed',int(coverage.observed_in_active.sum()),'absent',int(coverage.missing_expected_slots.sum()),'unknown_lower',int(coverage.lower_bound_unknown.sum()));print('longest_missing',runs.head(3).to_dict('records'))
