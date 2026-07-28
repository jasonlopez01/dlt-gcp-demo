#!/usr/bin/env python3
"""Aggregate benchmark run files into per-cell averages + modeled cost, and write a summary.

Reads secrets/benchmark/results/*__run*.json (written by run_matrix.py) and pricing.json, then
writes secrets/benchmark/aggregate.json (machine) and secrets/benchmark/SUMMARY.md (human /
blog-draft input). Cost is MODELED marginal cost per run (free tier not subtracted); see
DESIGN.md and pricing.json.

Usage: uv run python scripts/benchmark/analyze.py
"""

import json
import pathlib
import statistics

BENCH = pathlib.Path(__file__).resolve().parents[2] / "secrets" / "benchmark"
RESULTS = BENCH / "results"


def load_runs() -> list[dict]:
    runs = []
    for p in sorted(RESULTS.glob("*__run*.json")):
        runs.append(json.loads(p.read_text()))
    return runs


def mean(xs, ndigits=2):
    xs = [x for x in xs if x is not None]
    return round(statistics.mean(xs), ndigits) if xs else None


def cost_model(pricing: dict):
    r = pricing["rates"]
    compute_per_s = r["vcpu_second"] * 1 + r["gib_second"] * 1  # 1 vCPU, 1 GiB (Cloud Run task)
    batch_per_s = pricing.get("batch", {}).get("vm_per_second_standard", 0)  # whole e2-small VM

    def job_cost(billed_s):
        return round(billed_s * compute_per_s, 8) if billed_s else None

    def service_cost(billed_s):
        return round(billed_s * compute_per_s + r["per_request"], 8) if billed_s else None

    def batch_cost(billed_s):  # Batch bills the whole VM for its lifetime (incl. provisioning)
        return round(billed_s * batch_per_s, 8) if billed_s else None

    return compute_per_s, job_cost, service_cost, batch_cost


def main():
    pricing = json.loads((BENCH / "pricing.json").read_text())
    compute_per_s, job_cost, service_cost, batch_cost = cost_model(pricing)
    cost_fns = {"job": job_cost, "service": service_cost, "batch": batch_cost}
    runs = [r for r in load_runs() if r.get("status") == "ok"]

    cells = {}
    for r in runs:
        cells.setdefault((r["workload"], r["deploy"]), []).append(r)

    agg = []
    for (workload, deploy), rs in sorted(cells.items()):
        durations = [r.get("duration_sec") for r in rs]
        walls = [r.get("wall_sec") for r in rs]
        # exec_sec: job = start->done; batch = RUNNING->done (post-provision run)
        execs = [r.get("exec_sec") for r in rs]
        provs = [r.get("provision_sec") for r in rs]  # batch: VM boot overhead
        mems = [r.get("peak_memory_mb") for r in rs]
        rows = [r.get("total_rows") for r in rs]
        cost_fn = cost_fns[deploy]
        # billed seconds: job = exec (post-provision); batch = wall (whole VM lifetime incl. boot);
        # service = wall (request-based). work_cost uses pure pipeline duration for all.
        billed = execs if deploy == "job" else walls
        per_run_cost = [cost_fn(b) for b in billed]
        cold = sum(1 for r in rs if r.get("cold_start"))
        agg.append({
            "workload": workload,
            "deploy": deploy,
            "n": len(rs),
            "rows": rows[0] if rows and len(set(rows)) == 1 else rows,
            "duration_sec_mean": mean(durations),   # pure pipeline work
            "wall_sec_mean": mean(walls),           # end-to-end (service: request; job/batch: submit->done)
            "exec_sec_mean": mean(execs),           # job/batch: post-provision run
            "provision_sec_mean": mean(provs),      # batch: VM boot overhead
            "peak_memory_mb_mean": mean(mems),
            "cold_runs": cold,
            "work_cost_usd_mean": mean([cost_fn(d) for d in durations], 8),
            "billed_cost_usd_mean": mean(per_run_cost, 8),
            "billed_cost_usd_per_10k": mean([c * 10000 if c else None for c in per_run_cost], 2),
        })

    (BENCH / "aggregate.json").write_text(json.dumps(
        {"pricing_captured": pricing["captured_date"], "compute_usd_per_sec": compute_per_s, "cells": agg}, indent=2))

    # Markdown summary
    batch = pricing.get("batch", {})
    lines = ["# Service vs Job vs Batch — benchmark summary\n",
             f"Cloud Run pricing as of {pricing['captured_date']} ({pricing['region']}, Tier {pricing['region_tier']}); "
             f"compute ${compute_per_s:.8f}/sec for 1 vCPU + 1 GiB. Cloud Batch bills the whole "
             f"{batch.get('machine_type', 'e2-small')} VM at ${batch.get('vm_per_second_standard', 0):.8f}/sec "
             f"(standard). Cost is MODELED marginal (free tier not subtracted); verify rates before publishing.\n",
             "> **Caveat — mixed code versions.** The `service`/`job` cells are from earlier in the session "
             "(before jsonl-default staging + intra-run parallelism landed); the `batch` cells are on current "
             "code. Treat the Batch column as directional vs Service/Job, not a byte-for-byte apples-to-apples "
             "(e.g. `demo_api` row counts differ because its synthetic source is randomized per run).\n",
             "| Workload | Deploy | n | Rows | Work dur (s) | Wall (s) | Provision (s) | Exec (s) | Peak mem (MB) | Cold | "
             "Billed $/run | $/10k runs |",
             "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for c in agg:
        lines.append(
            f"| {c['workload']} | {c['deploy']} | {c['n']} | {c['rows']} | {c['duration_sec_mean']} | "
            f"{c['wall_sec_mean']} | {c['provision_sec_mean'] or '-'} | {c['exec_sec_mean'] or '-'} | "
            f"{c['peak_memory_mb_mean']} | {c['cold_runs']}/{c['n']} | {c['billed_cost_usd_mean']} | "
            f"{c['billed_cost_usd_per_10k']} |")
    lines += ["",
              "**Reading the columns:** *Work dur* is the pipeline's own compute time (identical metric across "
              "all three surfaces). *Wall* is end-to-end (service: HTTP round-trip incl. cold start; job: "
              "submit->complete incl. provisioning; batch: submit->complete incl. VM boot+teardown). "
              "*Provision* is the batch VM-boot overhead (RUNNING - queued); *Exec* is the post-provision run "
              "(job start->complete, or batch RUNNING->complete). The wall-minus-work gap is the invocation "
              "overhead. *Billed $/run* uses exec x compute rate (job), wall x compute rate + per-request fee "
              "(service, request-based), or wall x whole-VM rate (batch, billed for the VM's whole lifetime "
              "incl. provisioning). **Headline:** batch has the highest *latency* (flat ~70-80s provisioning "
              "tax) but the lowest *modeled cost* — the raw VM per-second rate undercuts Cloud Run's serverless "
              "premium enough to more than offset billing the whole VM lifetime; SPOT would widen that ~3x more."]
    (BENCH / "SUMMARY.md").write_text("\n".join(lines) + "\n")
    print(f"Wrote aggregate.json and SUMMARY.md from {len(runs)} ok runs across {len(agg)} cells.")
    for c in agg:
        print(f"  {c['workload']:16s} {c['deploy']:8s} n={c['n']} work={c['duration_sec_mean']}s "
              f"wall={c['wall_sec_mean']}s mem={c['peak_memory_mb_mean']}MB cold={c['cold_runs']}/{c['n']}")


if __name__ == "__main__":
    main()
