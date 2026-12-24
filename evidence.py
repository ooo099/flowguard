"""Offline evidence tools. Input is a lab JSON report on stdin. No network or writes."""
import argparse
import json
import sys

def summarize(report):
    rows = report["Rows"]
    data = {}
    for method in ("GetMeta", "GetStats"):
        calls = [r for r in rows if r["Method"] == method]
        for phase, subset in [
            ("fault", [r for r in calls if r["Phase"] in ("onset", "steady")]),
            ("steady", [r for r in calls if r["Phase"] == "steady"]),
            ("restored", [r for r in calls if r["Phase"] == "restored"])
        ]:
            n = sum(r["N"] for r in subset)
            bad = sum(r["Errors"] + r["Over40ms"] for r in subset)
            ok = [sum(r["OKByReplica"][i] for r in subset) for i in range(3)]
            if sum(ok) + sum(r["Errors"] for r in subset) != n or n <= 0:
                raise ValueError("incomplete report")
            data[method + "." + phase] = dict(n=n, bad=bad, bad_pct=round(bad*100/n,2), ok_by_replica=ok)
    return data

if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("tool", choices=["metrics", "events", "compare"])
    cli.add_argument("--policy",default="method")
    args = cli.parse_args()
    data = json.load(sys.stdin)
    reports = {r["Policy"]:r for r in (data if isinstance(data,list) else [data])}
    if args.tool == "compare":
        answer = {p:summarize(r) for p,r in reports.items()}
    elif args.tool == "events":
        answer = reports[args.policy]["Events"] or []
    else:
        answer = summarize(reports[args.policy])
    print(json.dumps(answer, indent=2))
