"""Aggregate counts from independent clients. Enforce consistent cohorts."""
import json,sys,pathlib,statistics,collections
def run(folder):
 files=sorted(pathlib.Path(folder).glob('*-*-*-*.json'))
 cohorts=collections.defaultdict(list)
 for f in files:
  d=json.loads(f.read_text())
  assert (d['QPS'],len(d['Windows']),sum(r['N'] for r in d['Rows']))==(500,15,7500)
  if d['Scenario']=='method' and d['Capacity']==0:cohorts[d['Policy']].append(d)
 assert len(cohorts)==5
 first=sorted(d['Seed'] for d in cohorts['rr'])
 assert len(set(first))==len(first)>0
 out={}
 for p,ds in sorted(cohorts.items()):
  assert sorted(d['Seed'] for d in ds)==first
  rates=[];bad=total=steady=keep=0;recover=[];detect=[]
  for d in ds:
   a=[r for r in d['Rows'] if r['Method']=='GetMeta' and r['Phase'] in ('onset','steady')]
   n=sum(r['N'] for r in a);b=sum(r['Errors']+r['Over40ms'] for r in a)
   assert n==1750
   rates.append(100*b/n);bad+=b;total+=n
   r=next(r for r in d['Rows'] if r['Method']=='GetStats' and r['Phase']=='steady')
   steady+=r['N'];keep+=r['OKByReplica'][2]
   for e in d['Events'] or []:
    if e['Action'].startswith('restore'):recover.append(e['Second']-9)
    if e['Action'].startswith('divert'):detect.append(e['Second']-2)
  out[p]=dict(rounds=len(ds),bad=bad,total=total,bad_pct=round(100*bad/total,2),
    min_median_max=[round(f(rates),2) for f in (min,statistics.median,max)],
    stats_replica2=keep,stats_total=steady,share=round(100*keep/steady,2),
    detect_seconds=detect,restore_seconds=recover)
 return out
if __name__=='__main__':print(json.dumps(run(sys.argv[1] if len(sys.argv)>1 else 'results'),indent=2))
