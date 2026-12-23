import json,csv,pathlib,collections
R=pathlib.Path(__file__).resolve().parents[2];O=R/'reports/phase00b/results';P=R/'data/portal-i205n-2026-11';check=json.loads((O/'freeway-lane-comparison.json').read_text()); inv={int(x['detector_id']):x for x in csv.DictReader((O/'candidate-detector-inventory.csv').open(encoding='utf8'))};f=json.loads((R/'reports/phase00/results/phase00b-stationlist.json').read_text())['features'];lookup=collections.defaultdict(dict)
for x in f:
 z=x['properties'];ref=z.get('reference_id','');
 if ref.startswith('freeway_'):lookup[z['stationid']]['freeway']=z
 elif ref.startswith('ramp_'):lookup[z['stationid']]['ramp']=z
det={x['detectorid']:x for x in json.loads((P/'detectors.json').read_text())}; station={x['properties']['stationid']:x['properties'] for x in json.loads((P/'stations.json').read_text())['features']}; rows=[]
for x in check['results']:
 did=x['detector_id']; sid=x['station_id']; df=det[did];fs=lookup[sid]['freeway']; ramp=lookup[sid].get('ramp');dv=float(df['milepost']);fv=float(fs['milepost']);sv=float(station[sid]['milepost']);rv=float(ramp['milepost']) if ramp and ramp.get('milepost') is not None else None
 rows.append({'detector_id':did,'station_id':sid,'lane':x['lane'],'station_name':fs['location'],'map_reference_id':fs['reference_id'],'detector_milepost':dv,'station_metadata_milepost':sv,'freeway_map_milepost':fv,'ramp_map_milepost':rv,'milepost_matches_freeway':abs(dv-fv)<.001,'milepost_matches_ramp':None if rv is None else abs(dv-rv)<.001,'comparison_date':x['date'],'speed_compared':x.get('speed',{}).get('compared'),'speed_mismatched':x.get('speed',{}).get('mismatched'),'occupancy_compared':x.get('occupancy',{}).get('compared'),'occupancy_mismatched':x.get('occupancy',{}).get('mismatched'),'chart_status':x['status'],'interpretation':'matches PORTAL freeway chart; physical lane placement and topology not independently surveyed'})
with (O/'i205n-freeway-view-matches.csv').open('w',encoding='utf8',newline='') as f:
 w=csv.DictWriter(f,fieldnames=rows[0].keys());w.writeheader();w.writerows(rows)
assert len(rows)==72 and all(r['chart_status']=='matched' and r['milepost_matches_freeway'] for r in rows)
print('72 detector chart matches;',len({r['station_id'] for r in rows}),'stations;',sum(r['ramp_map_milepost'] is not None for r in rows),'also have a ramp map entry.')
