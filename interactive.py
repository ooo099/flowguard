"""Interactive JSON-lines bridge to the read-only agent, e.g. for a coding assistant."""
import argparse,json,sys
from agent import snapshot,triage
def ask(seen):
 print(json.dumps({'observed':seen,'allowed':[t for t in ('overview','replicas','actions') if t not in seen]}),flush=True)
 return json.loads(sys.stdin.readline())
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('input');a=p.parse_args()
 with open(a.input) as f:data=snapshot(json.load(f))
 print(json.dumps(triage(data,ask),ensure_ascii=False))
