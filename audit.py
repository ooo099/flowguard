import json,pathlib,collections,sys
from agent import snapshot,triage,rule
def audit(folder):
 matrix=collections.Counter()
 for f in sorted(pathlib.Path(folder).glob('*-*-*-*.json')):
  d=json.loads(f.read_text())
  r=triage(snapshot(d),rule)
  true={'error':'method','churn':'missing'}.get(d['Scenario'],d['Scenario'])
  matrix[(true,r['label'])]+=1
 print(json.dumps([dict(expected=x,actual=y,count=n) for (x,y),n in sorted(matrix.items())],indent=2))
if __name__=='__main__':audit(sys.argv[1] if len(sys.argv)>1 else 'results')
