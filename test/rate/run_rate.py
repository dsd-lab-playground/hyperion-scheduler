#!/usr/bin/env python3
"""How many small one-CPU tasks a second the scheduler's master starts, against the number of nodes (bootstrap-compute #1807).

Runs the LinearTransform problem on one machine with N pretend nodes (the stand-ins of ../fault/bin for sbatch, ssh and
scontrol), so hyperion takes its remote launch path over real TCP connections, with S task slots a node. Every multiply
task sleeps --delay-ms, so the tasks are short one-CPU tasks whose worker only waits. Prints one JSON line: wall time,
tasks a second, and the per-task split of the master's slot count from its timer snapshot (Little's law on its samples).

Run inside a Slurm allocation (it uses the allocation's job id only to label processes):
  srun --overlap python3 test/rate/run_rate.py --exe <hyperion-scheduler-test> --out <folder> --nodes 6 --slots 4
"""
import argparse, glob, json, os, shutil, subprocess, sys, time
from pathlib import Path

FAULT_BIN = Path(__file__).resolve().parent.parent / "fault"


def split(stats_file, t_from):
    """Per-task means over the samples after t_from: counted in a slot, before the task's thread starts, in its thread
    outside the remote call, and in the remote call."""
    d = json.load(open(stats_file))
    S = [s for s in d["samples"] if s["seconds"] >= t_from]
    if len(S) < 3:
        return {}
    dt = S[-1]["seconds"] - S[0]["seconds"]
    n = S[-1]["finished"] - S[0]["finished"]
    if dt <= 0 or n <= 0:
        return {}
    mean = lambda k: sum(s[k] for s in S) / len(S)
    C, F, R = mean("cpusInUse"), mean("inFlight"), mean("running")
    rate = n / dt
    cpu = (S[-1]["runtime"]["cpuSeconds"] - S[0]["runtime"]["cpuSeconds"]) / dt
    timers = {k: v for k, v in d.get("timers", {}).items()}
    return dict(window_s=round(dt, 1), tasks=n, rate=round(rate, 2), master_cores=round(cpu, 3),
                slot_s=round(C / rate, 2), unspawned_s=round(max(C - F, 0) / rate, 2),
                thread_s=round(max(F - R, 0) / rate, 2), remote_s=round(R / rate, 2), timers=timers)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--exe", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--nodes", type=int, default=1, help="nodes, the master's own included")
    ap.add_argument("--slots", type=int, default=4, help="task slots a node (SLURM_NTASKS_PER_NODE)")
    ap.add_argument("--dim", type=int, default=30, help="LinearTransform width: dim^2 multiply tasks a layer")
    ap.add_argument("--shift", type=int, default=2, help="layers")
    ap.add_argument("--delay-ms", type=int, default=2000, help="each multiply task sleeps this long")
    ap.add_argument("--rts", default="", help="extra +RTS options for the master only, e.g. '-l -ol<file>'")
    ap.add_argument("--wait", type=float, default=3600)
    a = ap.parse_args()
    exe, out = str(Path(a.exe).resolve()), Path(a.out).resolve()
    job = os.environ.get("SLURM_JOB_ID") or sys.exit("run inside a Slurm allocation")
    nodes = ["agentbox"] + [f"fake{chr(ord('b') + i)}" for i in range(a.nodes - 1)]
    shutil.rmtree(out, ignore_errors=True)
    (out / "fault").mkdir(parents=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith("FAULT_")}
    env.update({
        "PATH": f"{FAULT_BIN}/bin:{env['PATH']}",
        "HYPERION_SCHEDULER_TEST_SITE": "local-slurm",
        "HYPERION_SCHEDULER_TEST_WORKER_WRAPPER": str(FAULT_BIN / "inject.sh"),
        "HYPERION_SCHEDULER_TEST_LOCAL_STORAGE": str(out / "node_local"),
        "FAULT_DIR": str(out / "fault"),
        "FAULT_NODES": " ".join(nodes),
        "SLURM_JOB_ID": str(job),
        "SLURM_NTASKS_PER_NODE": str(a.slots),
        "SLURM_JOB_NUM_NODES": str(len(nodes)),
        "SLURM_JOB_NODELIST": ",".join(nodes),
        "SLURMD_NODENAME": "agentbox",
    })
    for k in ("HYPERION_SCHEDULER_NODE_SUPERVISORS", "HYPERION_SCHEDULER_STATS_DIR", "HYPERION_SCHEDULER_TEST_SLOW_ELEMENT"):
        env.pop(k, None)
    cmd = [exe, "master", "--shift", str(a.shift), "--dim", str(a.dim), "--multiply-delay-ms", str(a.delay_ms),
           "--nodes", str(len(nodes)), "--ntasks-per-node", str(a.slots), "--time", "120", "--mem", "1G",
           "--base-dir", str(out)]
    if a.rts:
        cmd += ["+RTS"] + a.rts.split() + ["-RTS"]
    t0 = time.time()
    with open(out / "master.out", "w") as f:
        m = subprocess.Popen(cmd, env=env, stdout=f, stderr=subprocess.STDOUT, cwd=out)
    try:
        rc = m.wait(timeout=a.wait)
    except subprocess.TimeoutExpired:
        m.terminate(); rc = "timeout"
    wall = time.time() - t0
    stats = sorted(glob.glob(str(out / "logs" / "**" / "scheduler_stats_*.json"), recursive=True), key=os.path.getmtime)
    logs = "".join(Path(p).read_text(errors="replace") for p in glob.glob(str(out / "logs" / "**" / "*.log"), recursive=True))
    res = dict(nodes=a.nodes, slots=a.slots, total_slots=a.nodes * a.slots, dim=a.dim, shift=a.shift, delay_ms=a.delay_ms,
               rc=rc, wall_s=round(wall, 1), wrong="Wrong output vector" in logs,
               passes_computed=len(__import__("re").findall(r"Computed output vector", logs)), stats=stats)
    if stats:
        res["split"] = split(stats[-1], 30)
    print(json.dumps(res), flush=True)
    return 0 if rc == 0 and not res["wrong"] else 1


if __name__ == "__main__":
    sys.exit(main())
