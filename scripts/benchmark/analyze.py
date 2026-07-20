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
    compute_per_s = r["vcpu_second"] * 1 + r["gib_second"] * 1  # 1 vCPU, 1 GiB

    def job_cost(billed_s):
        return round(billed_s * compute_per_s, 8) if billed_s else None

    def service_cost(billed_s):
        return round(billed_s * compute_per_s + r["per_request"], 8) if billed_s else None

    return compute_per_s, job_cost, service_cost


def main():
    pricing = json.loads((BENCH / "pricing.json").read_text())
    compute_per_s, job_cost, service_cost = cost_model(pricing)
    runs = [r for r in load_runs() if r.get("status") == "ok"]

    cells = {}
    for r in runs:
        cells.setdefault((r["workload"], r["deploy"]), []).append(r)

    agg = []
    for (workload, deploy), rs in sorted(cells.items()):
        durations = [r.get("duration_sec") for r in rs]
        walls = [r.get("wall_sec") for r in rs]
        execs = [r.get("exec_sec") for r in rs]  # jobs only
        mems = [r.get("peak_memory_mb") for r in rs]
        rows = [r.get("total_rows") for r in rs]
        billed = execs if deploy == "job" else walls
        cost_fn = job_cost if deploy == "job" else service_cost
        per_run_cost = [cost_fn(b) for b in billed]
        cold = sum(1 for r in rs if r.get("cold_start"))
        agg.append({
            "workload": workload,
            "deploy": deploy,
            "n": len(rs),
            "rows": rows[0] if rows and len(set(rows)) == 1 else rows,
            "duration_sec_mean": mean(durations),   # pure pipeline work
            "wall_sec_mean": mean(walls),           # end-to-end (service: request; job: submit->done)
            "exec_sec_mean": mean(execs),           # jobs: start->done (post-provision)
            "peak_memory_mb_mean": mean(mems),
            "cold_runs": cold,
            "work_cost_usd_mean": mean([job_cost(d) if deploy == "job" else service_cost(d) for d in durations], 8),
            "billed_cost_usd_mean": mean(per_run_cost, 8),
            "billed_cost_usd_per_10k": mean([c * 10000 if c else None for c in per_run_cost], 2),
        })

    (BENCH / "aggregate.json").write_text(json.dumps(
        {"pricing_captured": pricing["captured_date"], "compute_usd_per_sec": compute_per_s, "cells": agg}, indent=2))

    # Markdown summary
    lines = ["# Job vs Service — benchmark summary\n",
             f"Pricing as of {pricing['captured_date']} ({pricing['region']}, Tier {pricing['region_tier']}); "
             f"compute ${compute_per_s:.8f}/sec for 1 vCPU + 1 GiB. Cost is MODELED marginal (free tier not "
             "subtracted); verify rates before publishing.\n",
             "| Workload | Deploy | n | Rows | Work dur (s) | Wall (s) | Exec (s) | Peak mem (MB) | Cold | "
             "Billed $/run | $/10k runs |",
             "|---|---|---|---|---|---|---|---|---|---|---|"]
    for c in agg:
        lines.append(
            f"| {c['workload']} | {c['deploy']} | {c['n']} | {c['rows']} | {c['duration_sec_mean']} | "
            f"{c['wall_sec_mean']} | {c['exec_sec_mean'] or '-'} | {c['peak_memory_mb_mean']} | "
            f"{c['cold_runs']}/{c['n']} | {c['billed_cost_usd_mean']} | {c['billed_cost_usd_per_10k']} |")
    lines += ["",
              "**Reading the columns:** *Work dur* is the pipeline's own compute time (identical metric "
              "both surfaces). *Wall* is end-to-end (service: HTTP round-trip incl. cold start; job: "
              "submit->complete incl. provisioning). *Exec* is the job's start->complete (post-provision). "
              "The wall-minus-work gap is the invocation overhead. *Billed $/run* uses exec (job) or wall "
              "(service, request-based) x compute rate, + per-request fee for the service."]
    (BENCH / "SUMMARY.md").write_text("\n".join(lines) + "\n")
    print(f"Wrote aggregate.json and SUMMARY.md from {len(runs)} ok runs across {len(agg)} cells.")
    for c in agg:
        print(f"  {c['workload']:16s} {c['deploy']:8s} n={c['n']} work={c['duration_sec_mean']}s "
              f"wall={c['wall_sec_mean']}s mem={c['peak_memory_mb_mean']}MB cold={c['cold_runs']}/{c['n']}")


if __name__ == "__main__":
    main()
