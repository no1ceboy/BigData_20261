import pathlib,json,csv,gzip,urllib.request,urllib.parse,datetime,concurrent.futures,time,math,collections,hashlib
R=pathlib.Path(__file__).resolve().parents[2];P=R/'data/portal-i205n-2026-11';O=R/'reports/phase00b/results'; entries=list(csv.DictReader((O/'candidate-detector-inventory.csv').open(encoding='utf8'))); sample={}
for day in ['2026-11-20','2026-11-24']:
 with gzip.open(P/(day+'.json.gz'),'rt',encoding='utf8') as f: events=json.load(f)
 for e in events:
  ts=int(datetime.datetime.fromisoformat(e['starttime']).timestamp()*1000);sample.setdefault(int(e['detector_id']),{}).setdefault(day,{})[ts]=e
selected=[e for e in entries if int(e['detector_id']) in sample];print('detectors',len(selected),flush=True)
def run(row):
 did=int(row['detector_id']);sid=row['station_id'];lane=row['lane_number'];days=sample[did];day=max(days,key=lambda k:len(days[k]));src=days[day];params=[('quantity1','speed'),('quantity2','occupancy'),('resolution','5min'),('lane',lane),('group','no'),('start_date',day),('end_date',day),('start_time','0.00'),('end_time','1440.00'),('reference_ids','freeway_'+sid),('group_stations','false'),('include_weather_data','false')]+[('days_of_week',str(x)) for x in range(1,8)];url='https://new.portal.its.pdx.edu/stations/twoquantities/?'+urllib.parse.urlencode(params);result={'detector_id':did,'station_id':int(sid),'lane':lane,'date':day,'reference_id':'freeway_'+sid,'url':url,'source_rows':len(src)}
 try:
  with urllib.request.urlopen(urllib.request.Request(url,headers={'User-Agent':'FreewayPulse academic data verification'}),timeout=40) as response:raw=response.read(1000000);result['http_status']=response.status
  d=json.loads(raw);group=d.get('data',{}).get('freeway',{});result['response_sha256']=hashlib.sha256(raw).hexdigest()
  for metric in ['speed','occupancy']:
   pts=group.get(metric,[]); matched=compared=mismatch=0; examples=[]
   for z in pts:
    if len(z)<2 or z[0] is None or z[1] is None:continue
    event=src.get(int(z[0])); v=event.get(metric) if event else None
    if event is None or v is None:continue
    compared+=1;eq=math.isclose(float(z[1]),float(v),rel_tol=1e-6,abs_tol=.015);matched+=int(eq);mismatch+=int(not eq)
    if not eq and len(examples)<2:examples.append({'chart':z[1],'api':v,'timestamp_ms':z[0]})
   result[metric]={'chart_points':len(pts),'compared':compared,'matched':matched,'mismatched':mismatch,'examples':examples}
  a=result['speed'];b=result['occupancy'];result['status']='matched' if a['compared']>=10 and b['compared']>=10 and a['mismatched']==0 and b['mismatched']==0 else 'insufficient_or_discrepant'
 except Exception as e:result['status']='request_failed';result['error']=str(e)[:250]
 print(did,'station',sid,'lane',lane,result['status'],result.get('speed',{}).get('compared'),flush=True);time.sleep(.5);return result
with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool: results=list(pool.map(run,selected))
output={'method':'PORTAL freeway station chart by metadata lane vs same detector API events at identical UTC instants; up to two small 1-day requests concurrently; chart and API may share backend','retrieved_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'criteria':'at least 10 comparable non-null points per metric; all agree within abs .015 or rel 1e-6','caveats':['Chart does not expose detector IDs; mappings inferred via lane and value comparison.','Freeway chart and freeway API may share a backend, so agreement is not independent physical verification.','Lane labels and future metadata may change; check every effective-dated dataset.'],'results':results};(O/'freeway-lane-comparison.json').write_text(json.dumps(output,indent=2)+'\n',encoding='utf8');print('SUMMARY',dict(collections.Counter(x['status'] for x in results)),flush=True)
