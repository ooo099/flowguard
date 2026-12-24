"""Paired trials. Each process gets its own three loopback servers."""
import argparse, concurrent.futures, subprocess, json, pathlib, random
def run(job):
    scenario,mode,seed,slots=job
    cmd=[args.bin,'-scenario',scenario,'-policy',mode,'-seed',str(seed),'-slots',str(slots)]
    p=subprocess.run(cmd,capture_output=True,timeout=35)
    if p.returncode: raise RuntimeError(p.stderr.decode())
    data=json.loads(p.stdout)[0]
    assert sum(r["N"] for r in data["Rows"])==7500
    (dest/f'{scenario}-{mode}-{seed}-{slots}.json').write_text(json.dumps(data,separators=(',',':'))+'\n')
    return job
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--bin',default='./flowguard')
    ap.add_argument('--out',default='rerun')
    ap.add_argument('--rounds',default=10,type=int)
    args=ap.parse_args()
    dest=pathlib.Path(args.out);dest.mkdir(exist_ok=True)
    with concurrent.futures.ThreadPoolExecutor(5) as ex:
        for seed in range(100,100+args.rounds):
            jobs=[('method',p,seed,0) for p in ['rr','p2c','ewma','node','method']]
            random.Random(seed).shuffle(jobs)
            print(list(ex.map(run,jobs)),flush=True)
        print(list(ex.map(run,[(s,'method',42,0) for s in ['node','shared','error','churn','healthy']])),flush=True)
        print(list(ex.map(run,[('method',p,43,4) for p in ['rr','p2c','ewma','node','method']])),flush=True)
