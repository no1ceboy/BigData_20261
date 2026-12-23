import json,csv,pathlib,collections,math,datetime
R=pathlib.Path(__file__).resolve().parents[2];p=R/'data/portal-i205n-2026-11';out=R/'reports/phase00b/results';out.mkdir(parents=True,exist_ok=True)
det=json.loads((p/'detectors.json').read_text()); high={x['highwayid']:x for x in json.loads((p/'highways.json').read_text())}; features=json.loads((R/'reports/phase00/results/phase00b-stationlist.json').read_text())['features']; byid=collections.defaultdict(list)
for f in features:byid[f['properties'].get('stationid')].append(f['properties'])
historical={int(x['stationid']):x for x in csv.DictReader((R/'reports/phase00/results/phase00b-historical-freeway_stations.csv').open())}; src={f['properties']['stationid']:f for f in json.loads((p/'stations.json').read_text())['features']}; rows=[]; stations={}
for x in det:
 if x.get('highwayid') not in range(1,13):continue
 st=x['stationid']; h=high[x['highwayid']]; group=byid.get(st,[]); matches=[v for v in group if v.get('reference_id')=='freeway_'+str(st) and v.get('highway')==h['highwayname'] and str(v.get('direction','')).upper() in ({'NORTH':'NB','SOUTH':'SB','EAST':'EB','WEST':'WB'}.get(h['direction'],''),h['direction'])]; ramps=[v for v in group if v.get('type','').lower().endswith('ramp')]; station=matches[0] if len(matches)==1 else {}; loc=station.get('location',''); history=historical.get(st,{}); rampword='ramp' in loc.lower(); legacyconflict=bool(history and history.get('stationclass')!='1'); status='uncertain' if not station or rampword or legacyconflict else 'portal_map_mainline_candidate'; reason='map categorizes freeway namespace; detector-to-map source join unverified';
 if rampword:reason+='; location contains ramp'
 if legacyconflict:reason+='; historical station class conflict'
 if ramps:reason+='; station ID also used by ramp namespace'
 row={'detector_id':x['detectorid'],'station_id':st,'highway_id':x['highwayid'],'highway':h['highwayname'],'direction':h['direction'],'lane_number':x.get('lanenumber'),'detector_title':x.get('detectortitle'),'active_dates':x.get('active_dates'),'portal_map_type':station.get('type'),'portal_reference_id':station.get('reference_id'),'station_location':loc,'ramp_namespace_same_id':bool(ramps),'historical_2011_class_same_station_id':history.get('stationclass'),'classification':status,'reason':reason};rows.append(row);stations[(st,x['highwayid'])]=station
cols=list(rows[0]);
with (out/'candidate-detector-inventory.csv').open('w',encoding='utf8',newline='') as f:w=csv.DictWriter(f,fieldnames=cols);w.writeheader();w.writerows(rows)
summary=collections.defaultdict(collections.Counter)
for x in rows:summary[(x['highway'],x['direction'])][x['classification']]+=1
print('classification',collections.Counter(x['classification'] for x in rows));print('ramp namespace overlaps',sum(x['ramp_namespace_same_id'] for x in rows));print('BY_ROUTE',dict((str(k),dict(v)) for k,v in summary.items()));print('unique_stations',len(stations))
# Compare 2011 official edges with present map IDs; shared IDs alone cannot validate physical identity.
edges=[]
for sid,h in historical.items():
 if h.get('highwayid')!='3' or h.get('stationclass')!='1':continue
 target=int(h['downstream'] or 0)
 if target:
  m=historical.get(target); edges.append({'from_station_2011':sid,'to_station_2011':target,'from_name_2011':h['locationtext'],'to_name_2011':m['locationtext'] if m else None,'historical_source_verified':True,'current_2026_status':'unverified: ID and topology can change','from_current_map':bool(byid.get(sid)),'to_current_map':bool(byid.get(target))})
with (out/'historical-i205n-edges.csv').open('w',encoding='utf8',newline='') as f:
 if edges:w=csv.DictWriter(f,fieldnames=edges[0]);w.writeheader();w.writerows(edges)
# Assess whether station API projected geometry approximately equals Web Mercator of map WGS84 points.
diffs=[]
for sid,f in src.items():
 g=f.get('geometry') or {};coords=g.get('coordinates'); match=[v for v in byid.get(sid,[]) if v.get('reference_id')=='freeway_'+str(sid) and v.get('lat') and v.get('lon')]
 if not coords or len(match)!=1:continue
 try:
  lat=float(match[0]['lat']);lon=float(match[0]['lon']); xx=6378137*math.radians(lon); yy=6378137*math.log(math.tan(math.pi/4+math.radians(lat)/2)); diffs.append(math.hypot(coords[0]-xx,coords[1]-yy))
 except (ValueError,TypeError):pass
result={'inventory_rows':len(rows),'classification_counts':dict(collections.Counter(x['classification'] for x in rows)),'ramp_namespace_same_id_detector_rows':sum(x['ramp_namespace_same_id'] for x in rows),'historical_2011_i205n_edges':len(edges),'projected_comparison_points':len(diffs),'projected_vs_epsg3857_max_error_m':max(diffs) if diffs else None,'projected_vs_epsg3857_median_error_m':sorted(diffs)[len(diffs)//2] if diffs else None,'warning':'Map stationlist declares EPSG:4326; projected stationmetadata CRS not declared. Match to Web Mercator is an inference, not official source declaration. Historical edges valid only for 2011.'};(out/'metadata-findings.json').write_text(json.dumps(result,indent=2)+'\n',encoding='utf8');print(json.dumps(result,indent=2))
# Export one row per highway/station, preserving ambiguity in the detector inventory.
groups=collections.defaultdict(list)
for x in rows:groups[(x['highway'],x['direction'],x['highway_id'],x['station_id'])].append(x)
fields=['highway','direction','highway_id','station_id','location','portal_reference_id','map_type','detectors','uncertain_detectors','ramp_namespace_same_id','classification']
with (out/'candidate-station-inventory.csv').open('w',encoding='utf8',newline='') as f:
 w=csv.DictWriter(f,fieldnames=fields);w.writeheader()
 for key,items in sorted(groups.items()):
  first=items[0];w.writerow(dict(zip(fields,[*key,first['station_location'],first['portal_reference_id'],first['portal_map_type'],len(items),sum(x['classification']=='uncertain' for x in items),any(x['ramp_namespace_same_id'] for x in items),'uncertain' if any(x['classification']=='uncertain' for x in items) else 'portal_map_mainline_candidate'])))
