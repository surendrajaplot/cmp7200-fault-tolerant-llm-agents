"""Pilot experiments P1 (RQ1) and P2 (RQ2). Writes one JSON line per run."""
import sys, json, run

def main(out_path, quick=False):
    run.start_redis()
    plan, init, stream, n = run.load_data()
    meta = {"dataset_rows_clean": n, "replay_events": len(stream), "workflows": len(plan),
            "tasks_per_run": sum(len(c) for _, c in plan)}
    seeds = [1] if quick else [1, 2, 3]
    cfgs = []
    # P1: scaling x shared-state design, no faults
    for w in [2, 4, 8]:
        for mode, rec in [("baseline", "none"), ("versioned", "dependency"), ("partitioned", "dependency")]:
            for s in seeds:
                cfgs.append(dict(exp="P1", mode=mode, workers=w, W=5, rate=20, fault=None, recovery=rec,
                                 standby=mode != "baseline", seed=s))
    # P2: faults at fixed medium load (4 workers, 5 concurrent workflows)
    seeds2 = [1] if quick else [1, 2, 3, 4, 5]
    for s in seeds2:
        common = dict(exp="P2", workers=4, W=5, rate=20, seed=s)
        cfgs += [
            {**common, "mode": "baseline", "fault": "worker_gen", "recovery": "whole_on_timeout", "standby": False},
            {**common, "mode": "partitioned", "fault": "worker_gen", "recovery": "dependency", "standby": True},
            {**common, "mode": "noidem", "fault": "worker_postwrite", "recovery": "dependency", "standby": True},
            {**common, "mode": "partitioned", "fault": "worker_postwrite", "recovery": "dependency", "standby": True},
            {**common, "mode": "partitioned", "fault": "orch", "recovery": "dependency", "standby": False, "limit": 40},
            {**common, "mode": "partitioned", "fault": "orch", "recovery": "dependency", "standby": True},
            {**common, "mode": "partitioned", "fault": "plant", "recovery": "none", "standby": True},
            {**common, "mode": "partitioned", "fault": "plant", "recovery": "whole", "standby": True},
            {**common, "mode": "partitioned", "fault": "plant", "recovery": "dependency", "standby": True},
        ]
    with open(out_path, "w") as f:
        f.write(json.dumps({"meta": meta}) + "\n"); f.flush()
        for i, c in enumerate(cfgs):
            c.setdefault("limit", 90)
            o = run.run(c, plan, init, stream)
            f.write(json.dumps(o) + "\n"); f.flush()
            print(i + 1, "/", len(cfgs), c["exp"], c["mode"], c["fault"], c["workers"], flush=True)

if __name__ == "__main__":
    main(sys.argv[1], quick=len(sys.argv) > 2)
