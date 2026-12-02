import json,urllib.request,urllib.parse,time,datetime,pathlib,hashlib
out=pathlib.Path('reports/phase00b/results');out.mkdir(parents=True,exist_ok=True); results=[]
for date in ['2024-05-15','2025-05-15','2026-05-15']:
 for highway in [1,3,7,11]:
  p={'start_date':date,'end_date':date,'highway_id':highway,'resolution':'00:05:00','format':'json'};url='https://new.portal.its.pdx.edu/highways/api/freewaydata/?'+urllib.parse.urlencode(p);start=time.monotonic(); item={'url':url,'date':date,'highway_id':highway,'request_utc':datetime.datetime.now(datetime.timezone.utc).isoformat()}
  try:
   with urllib.request.urlopen(urllib.request.Request(url,headers={'User-Agent':'FreewayPulse academic project'}),timeout=25) as r: raw=r.read(1024*1024+1);item['status']=r.status
   if len(raw)>1024*1024:raise ValueError('response exceeds 1 MiB limit')
   d=json.loads(raw);assert isinstance(d,list);item.update(bytes=len(raw),rows=len(d),detectors=sorted({x.get('detector_id') for x in d}),times=sorted({x.get('starttime') for x in d}),sha256=hashlib.sha256(raw).hexdigest())
  except Exception as e:item['error']=str(e)
  item['seconds']=round(time.monotonic()-start,3);results.append(item);print(date,highway,'rows',item.get('rows'),'seconds',item['seconds'],'error',item.get('error'),flush=True);time.sleep(1)
(out/'historical-probes.json').write_text(json.dumps(results,indent=2)+'\n',encoding='utf8')
