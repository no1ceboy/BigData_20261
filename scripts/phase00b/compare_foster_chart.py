import csv,gzip,json,hashlib,pathlib,math
root=pathlib.Path(__file__).resolve().parents[2]; chart=pathlib.Path.home()/'Downloads/chart.csv'; data=root/'data/portal-i205n-2026-11/2026-11-24.json.gz'; output=root/'reports/phase00b/results/foster-chart-comparison.json'
with chart.open(encoding='utf-8-sig',newline='') as f:rows=list(csv.DictReader(f))
with gzip.open(data,'rt',encoding='utf8') as f: events=[x for x in json.load(f) if x['detector_id'] in (102299,102300,102301,102302)]
bykey={(x['detector_id'],x['starttime'][:19].replace('T',' ')):x for x in events}; results={}
for detector in (102299,102300,102301,102302):
 stats={'matched_time':0,'speed_match':0,'occupancy_match':0,'missing_time':0}
 for row in rows:
  event=bykey.get((detector,row['DateTime']))
  if event is None:stats['missing_time']+=1;continue
  stats['matched_time']+=1
  for c,k in (('Speed','speed'),('Occupancy','occupancy')):
   try:ok=math.isclose(float(row[c]),float(event[k]),rel_tol=1e-6,abs_tol=.015)
   except (ValueError,TypeError):ok=not row[c] and event[k] is None
   if ok:stats[k+'_match']+=1
 results[str(detector)]=stats
assert len(rows)==176 and results['102300']['matched_time']==176 and results['102300']['speed_match']==176 and results['102300']['occupancy_match']==176
result={'chart_file':'chart.csv','chart_sha256':hashlib.sha256(chart.read_bytes()).hexdigest(),'traffic_file':data.name,'traffic_sha256':hashlib.sha256(data.read_bytes()).hexdigest(),'chart_rows':len(rows),'date':'2026-11-24','time_interpretation':'naive chart timestamps matched local timestamp text; offset not present in chart','numeric_tolerance':{'absolute':.015,'relative':1e-6},'comparison':results,'chart_occupancy_above_100':sum(float(x['Occupancy'])>100 for x in rows),'user_reported_ui_context':'Foster 1047 ODOT / freeway and lane 3 were requested; user screenshot shows freeway metrics, but station and lane selections are not encoded in chart','limitations':'One detector, one day, depends on user-reported selection; not a provider schema guarantee for every detector.'}
output.write_text(json.dumps(result,indent=2)+'\n',encoding='utf8');print(json.dumps(result,indent=2))
