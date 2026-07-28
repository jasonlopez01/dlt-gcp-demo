#!/usr/bin/env python3
"""Job-vs-Service ingestion benchmark harness.

Runs the same pipelines two ways on Cloud Run — as a Service (the FastAPI app over HTTP) and as a
Job (the Typer CLI as a job execution) — and captures rows / duration / wall / peak-memory / cost
inputs per run. See secrets/benchmark/DESIGN.md.

Design notes that matter for the data:
- Both surfaces return the identical PipelineRunResult (service = HTTP body; job = a greppable
  `--output json` log line), so rows and pipeline duration_sec are captured the same way.
- Peak memory + service cold/warm come from Cloud Logging, queried after a short flush delay.
- Each completed run is written to results/<workload>__<deploy>__run<N>.json immediately, and the
  harness skips cells that already have a result file, so it resumes after any interruption.

Usage:
    uv run python scripts/benchmark/run_matrix.py --smoke   # 1 svc + 1 job, no cooldown (validate)
    uv run python scripts/benchmark/run_matrix.py           # full matrix (long-running)
"""

import argparse
import datetime as dt
import json
import pathlib
import subprocess
import time

PROJECT = "luna-minor"
REGION = "us-west1"
SERVICE = "dlt-gcp-demo-stage"
JOB = "dlt-gcp-demo-stage"

ROOT = pathlib.Path(__file__).resolve().parents[2]
RESULTS_DIR = ROOT / "secrets" / "benchmark" / "results"
BATCH_SUBMIT = str(ROOT / "scripts" / "submit_cloud_batch_job.sh")
DEPLOY_CONFIG = "stage.deploy.env"  # Batch submit reuses the deploy config
COOLDOWN_SEC = 10 * 60
RUNS_PER_CELL = 3
LOG_FLUSH_SEC = 30  # wait for Cloud Logging to ingest before querying memory / cold-start
JOB_POLL_SEC = 15
JOB_MAX_WAIT_SEC = 3600

# One param spec per workload drives both the API query string and the CLI args, so they can't drift.
# Order: short/low-exposure workloads first so each (kill-prone) relaunch bags the achievable runs
# before the long service requests, which are fragile when the harness process is suspended mid-call.
WORKLOADS = [
    {"id": "demo_api", "pipeline": "demo_api", "params": {"start": "2020-01-01"}},
    {"id": "weather_history", "pipeline": "weather_history", "params": {"start": "2023-01-01", "end": "2024-12-31"}},
    {"id": "stocks", "pipeline": "stocks", "params": {"start": "2023-01-01", "end": "2024-12-31"}},
    {"id": "pokemon", "pipeline": "pokemon", "params": {}},
]


def sh(args: list[str], timeout: int = 3700) -> tuple[int, str, str]:
    p = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    return p.returncode, p.stdout, p.stderr


def now_utc() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def rfc3339(t: dt.datetime) -> str:
    return t.astimezone(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def api_path(wl: dict) -> str:
    q = ["full=true"] + [f"{k}={v}" for k, v in wl["params"].items()]
    return f"/api/pipelines/{wl['pipeline']}/runs?" + "&".join(q)


def cli_args(wl: dict) -> str:
    parts = [f"run {wl['pipeline']} --full"]
    for k, v in wl["params"].items():
        parts.append(f"--{k} {v}")
    parts.append("--output json")
    return " ".join(parts)


# ── Cloud Logging helpers ──


def _log_read(filter_str: str, limit: int = 3000) -> list[str]:
    rc, out, err = sh(
        ["gcloud", "logging", "read", filter_str, "--project", PROJECT,
         "--freshness", "2h", "--limit", str(limit), "--format", "value(textPayload)"],
        timeout=180,
    )
    if rc != 0:
        print(f"  ! logging read failed: {err.strip()[:200]}")
        return []
    return [ln for ln in out.splitlines() if ln.strip()]


def _log_json_payload(filter_str: str) -> dict | None:
    """Read the newest matching log entry's jsonPayload (the auto-parsed --output json result)."""
    rc, out, err = sh(
        ["gcloud", "logging", "read", filter_str, "--project", PROJECT,
         "--freshness", "2h", "--limit", "1", "--format", "json"],
        timeout=180,
    )
    if rc != 0 or not out.strip():
        return None
    entries = json.loads(out)
    return entries[0].get("jsonPayload") if entries else None


def _service_request_latency(pipeline: str, start: dt.datetime, end: dt.datetime) -> float | None:
    """Cloud Run's own request-log latency for the run's request (seconds).

    Measured server-side at the Cloud Run frontend, so it's immune to the client being suspended
    mid-request (unlike curl's time_total). Runs are sequential + spaced, so one request matches.
    """
    base = (f'resource.type="cloud_run_revision" AND resource.labels.service_name="{SERVICE}" '
            f'AND httpRequest.requestUrl:"/api/pipelines/{pipeline}/runs"')
    rc, out, _ = sh(
        ["gcloud", "logging", "read", _window_filter(base, start, end), "--project", PROJECT,
         "--freshness", "2h", "--limit", "1", "--format", "value(httpRequest.latency)"],
        timeout=180,
    )
    if rc != 0 or not out.strip():
        return None
    val = out.strip().split()[0].rstrip("s")  # e.g. "178.305123s"
    try:
        return float(val)
    except ValueError:
        return None


def _peak_memory_mb(lines: list[str]) -> float | None:
    peaks = []
    for ln in lines:
        if "Memory usage:" in ln:
            try:
                peaks.append(float(ln.split("Memory usage:")[1].split("MB")[0].strip()))
            except (IndexError, ValueError):
                pass
    return max(peaks) if peaks else None


def _window_filter(base: str, start: dt.datetime, end: dt.datetime) -> str:
    pad_start = rfc3339(start - dt.timedelta(seconds=5))
    pad_end = rfc3339(end + dt.timedelta(seconds=10))
    return f'{base} AND timestamp>="{pad_start}" AND timestamp<="{pad_end}"'


# ── Service run ──


def service_url() -> str:
    rc, out, _ = sh(["gcloud", "run", "services", "describe", SERVICE, "--project", PROJECT,
                     "--region", REGION, "--format", "value(status.url)"])
    return out.strip()


def id_token() -> str:
    _, out, _ = sh(["gcloud", "auth", "print-identity-token"])
    return out.strip()


def run_service(wl: dict) -> dict:
    url = service_url()
    token = id_token()
    started = now_utc()
    rc, out, err = sh(
        ["curl", "-s", "-S", "--max-time", "3600", "-X", "POST",
         "-H", f"Authorization: Bearer {token}",
         "-w", "\n__TIME__%{time_total}__CODE__%{http_code}", f"{url}{api_path(wl)}"],
        timeout=3700,
    )
    ended = now_utc()
    body, _, meta = out.rpartition("__TIME__")
    curl_wall = code = None
    if "__CODE__" in meta:
        t, _, c = meta.partition("__CODE__")
        curl_wall = float(t.strip()) if t.strip() else None
        code = c.strip()
    body_result = json.loads(body.strip()) if (code == "200" and body.strip().startswith("{")) else None

    time.sleep(LOG_FLUSH_SEC)
    base = f'resource.type="cloud_run_revision" AND resource.labels.service_name="{SERVICE}"'
    # Result: HTTP body fast-path, else recover from logs — the API logs the PipelineRunResult to
    # jsonPayload, so a long run that outlived a suspended client is still captured.
    result = body_result if (body_result and "row_counts" in body_result) else \
        _log_json_payload(_window_filter(f'{base} AND jsonPayload.pipeline_name="{wl["pipeline"]}"', started, ended))
    server_latency = _service_request_latency(wl["pipeline"], started, ended)
    mem = _peak_memory_mb(_log_read(_window_filter(f'{base} AND textPayload:"Memory usage"', started, ended)))
    cold_hits = _log_read(_window_filter(
        f'{base} AND (textPayload:"Application startup complete" OR textPayload:"Started server process")',
        started, ended), limit=5)

    if not (result and "row_counts" in result):
        return {"status": "error", "http_code": code, "error": (err or body)[:500],
                "curl_wall_sec": curl_wall, "server_latency_sec": server_latency,
                "started": rfc3339(started), "ended": rfc3339(ended)}
    return {
        "status": "ok",
        "result": result,
        "wall_sec": server_latency or curl_wall,  # server-side latency preferred (client-suspension-proof)
        "server_latency_sec": server_latency,
        "curl_wall_sec": curl_wall,
        "recovered_from_logs": body_result is None,
        "peak_memory_mb": mem,
        "cold_start": bool(cold_hits),
        "started": rfc3339(started),
        "ended": rfc3339(ended),
    }


# ── Job run ──


def run_job(wl: dict) -> dict:
    started = now_utc()
    rc, out, err = sh(
        ["gcloud", "run", "jobs", "execute", JOB, "--project", PROJECT, "--region", REGION,
         "--update-env-vars", f"CLI_ARGS={cli_args(wl)}", "--async", "--format", "value(metadata.name)"],
        timeout=300,
    )
    exec_name = out.strip().splitlines()[-1].strip() if out.strip() else ""
    if rc != 0 or not exec_name:
        return {"status": "error", "error": f"execute failed: {(err or out)[:300]}"}

    # Poll the execution to completion.
    submit_t = start_t = complete_t = None
    succeeded = False
    deadline = time.time() + JOB_MAX_WAIT_SEC
    while time.time() < deadline:
        rc, out, _ = sh(["gcloud", "run", "jobs", "executions", "describe", exec_name,
                         "--project", PROJECT, "--region", REGION, "--format", "json"], timeout=120)
        if rc == 0 and out.strip():
            ex = json.loads(out)
            status = ex.get("status", {})
            submit_t = ex.get("metadata", {}).get("creationTimestamp")
            start_t = status.get("startTime")
            complete_t = status.get("completionTime")
            conds = {c.get("type"): c.get("status") for c in status.get("conditions", [])}
            if complete_t:
                succeeded = conds.get("Completed") == "True" and status.get("succeededCount", 0) >= 1
                break
        time.sleep(JOB_POLL_SEC)
    ended = now_utc()

    def _delta(a, b):
        if not (a and b):
            return None
        pa = dt.datetime.fromisoformat(a.replace("Z", "+00:00"))
        pb = dt.datetime.fromisoformat(b.replace("Z", "+00:00"))
        return (pb - pa).total_seconds()

    # wall_sec = submit -> complete (end-to-end, what a caller waits); exec_sec = start -> complete
    # (post-provision run, closer to billed time). Provision overhead ~= wall - exec.
    wall = _delta(submit_t, complete_t)
    exec_sec = _delta(start_t, complete_t)

    time.sleep(LOG_FLUSH_SEC)
    base = f'resource.type="cloud_run_job" AND labels."run.googleapis.com/execution_name"="{exec_name}"'
    # The `--output json` line is valid JSON, so Cloud Run's logging agent auto-parses it into
    # jsonPayload (not textPayload) — read the result from there. Memory lines are formatted
    # strings, so they stay in textPayload.
    result = _log_json_payload(f'{base} AND jsonPayload.pipeline_name="{wl["pipeline"]}"')
    mem = _peak_memory_mb(_log_read(f'{base} AND textPayload:"Memory usage"'))
    return {
        "status": "ok" if (succeeded and result) else "error",
        "error": None if (succeeded and result) else "execution failed or no json result line",
        "execution": exec_name,
        "result": result,
        "wall_sec": wall,
        "exec_sec": exec_sec,
        "peak_memory_mb": mem,
        "cold_start": True,  # jobs always provision fresh
        "started": rfc3339(started),
        "ended": rfc3339(ended),
    }


# ── Cloud Batch run (CLI on a Compute Engine VM) ──


def run_batch(wl: dict) -> dict:
    """Submit the same CLI run as a Cloud Batch job, poll to completion, capture metrics.

    Batch provisions a VM per submit, so `wall` splits into provisioning (submit->RUNNING, the VM
    boot overhead) and exec (RUNNING->complete). Result + memory come from Cloud Logging like the
    Cloud Run job. VM is e2-small (bigger than Cloud Run's 1 vCPU/1GiB) — a resource caveat.
    """
    started = now_utc()
    # Reuse the production submit script; parse the generated job name from its output.
    rc, out, err = sh(["bash", BATCH_SUBMIT, DEPLOY_CONFIG] + cli_args(wl).split(), timeout=300)
    job_name = ""
    for line in out.splitlines():
        if "Batch job:" in line:
            job_name = line.split("Batch job:")[1].strip()
            break
    if rc != 0 or not job_name:
        return {"status": "error", "error": f"submit failed: {(err or out)[:300]}"}

    # Poll the Batch job to a terminal state; pull transition timestamps from statusEvents.
    events = []
    state = None
    job_uid = None
    deadline = time.time() + JOB_MAX_WAIT_SEC
    while time.time() < deadline:
        rc, out, _ = sh(["gcloud", "batch", "jobs", "describe", job_name, "--location", REGION,
                         "--project", PROJECT, "--format", "json"], timeout=120)
        if rc == 0 and out.strip():
            j = json.loads(out)
            job_uid = j.get("uid")
            st = j.get("status", {})
            state = st.get("state")
            events = st.get("statusEvents", [])
            if state in ("SUCCEEDED", "FAILED"):
                break
        time.sleep(JOB_POLL_SEC)
    ended = now_utc()

    def _event_time(substr):
        for e in events:
            if substr in (e.get("description") or ""):
                return e.get("eventTime")
        return None

    def _delta(a, b):
        if not (a and b):
            return None
        pa = dt.datetime.fromisoformat(a.replace("Z", "+00:00"))
        pb = dt.datetime.fromisoformat(b.replace("Z", "+00:00"))
        return round((pb - pa).total_seconds(), 2)

    queued_t = _event_time("to QUEUED") or (events[0].get("eventTime") if events else None)
    running_t = _event_time("to RUNNING")
    done_t = _event_time("to SUCCEEDED") or _event_time("to FAILED")
    wall = _delta(queued_t, done_t)  # submit -> complete (what a caller waits)
    provision_sec = _delta(queued_t, running_t)  # VM boot overhead
    exec_sec = _delta(running_t, done_t)  # post-provision run

    time.sleep(LOG_FLUSH_SEC)
    # Batch logs key the job by resource.labels.job_id, whose VALUE is the job UID (not the name);
    # the --output json result is auto-parsed into jsonPayload (like Cloud Run), memory in textPayload.
    base = f'resource.type="batch.googleapis.com/Job" AND resource.labels.job_id="{job_uid}"'
    result = _log_json_payload(f'{base} AND jsonPayload.pipeline_name="{wl["pipeline"]}"')
    mem = _peak_memory_mb(_log_read(f'{base} AND textPayload:"Memory usage"'))
    return {
        "status": "ok" if (state == "SUCCEEDED" and result) else "error",
        "error": None if (state == "SUCCEEDED" and result) else f"batch state={state} or no json result",
        "batch_job": job_name,
        "result": result,
        "wall_sec": wall,
        "provision_sec": provision_sec,
        "exec_sec": exec_sec,
        "peak_memory_mb": mem,
        "cold_start": True,  # every submit provisions a fresh VM
        "started": rfc3339(started),
        "ended": rfc3339(ended),
    }


# ── Matrix ──


def build_plan() -> list[tuple[dict, str, int]]:
    """Order: per workload, cycle service/job/batch with a cooldown between each (3 of each)."""
    plan = []
    for wl in WORKLOADS:
        for i in range(1, RUNS_PER_CELL + 1):
            plan.append((wl, "service", i))
            plan.append((wl, "job", i))
            plan.append((wl, "batch", i))
    return plan


def result_path(wl: dict, deploy: str, run_no: int) -> pathlib.Path:
    return RESULTS_DIR / f"{wl['id']}__{deploy}__run{run_no}.json"


def do_run(wl: dict, deploy: str, run_no: int) -> dict:
    record = {"workload": wl["id"], "pipeline": wl["pipeline"], "params": wl["params"],
              "deploy": deploy, "run_no": run_no, "captured_at": rfc3339(now_utc())}
    outcome = {"service": run_service, "job": run_job, "batch": run_batch}[deploy](wl)
    record.update(outcome)
    res = outcome.get("result") or {}
    rows = sum(res.get("row_counts", {}).values()) if res else None
    record["total_rows"] = rows
    record["duration_sec"] = res.get("duration_sec")
    return record


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--smoke", action="store_true", help="1 run per deploy on demo_api, no cooldown")
    ap.add_argument("--batch-only", action="store_true", help="only the batch cells (keep existing svc/job results)")
    ap.add_argument("--cooldown", type=int, default=COOLDOWN_SEC, help="seconds between runs")
    args = ap.parse_args()
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    if args.smoke:
        demo = next(w for w in WORKLOADS if w["id"] == "demo_api")
        plan, cooldown, suffix = [(demo, "batch", 0)], 0, "smoke"
    elif args.batch_only:
        plan = [(wl, "batch", i) for wl in WORKLOADS for i in range(1, RUNS_PER_CELL + 1)]
        cooldown, suffix = args.cooldown, "run"
    else:
        plan, cooldown, suffix = build_plan(), args.cooldown, "run"

    print(f"Benchmark: {len(plan)} runs, cooldown {cooldown}s -> ~{len(plan) * (cooldown + 180) / 3600:.1f}h")
    for idx, (wl, deploy, run_no) in enumerate(plan):
        path = result_path(wl, deploy, run_no) if suffix == "run" else RESULTS_DIR / f"{wl['id']}__{deploy}__smoke.json"
        # Resume: skip only cells that already succeeded. An errored file (e.g. a run the
        # environment suspended mid-request) is retried on relaunch.
        if path.exists() and json.loads(path.read_text()).get("status") == "ok":
            print(f"[{idx + 1}/{len(plan)}] skip (ok): {path.name}")
            continue
        label = f"{wl['id']} / {deploy} / run{run_no}"
        print(f"[{idx + 1}/{len(plan)}] {rfc3339(now_utc())}  START {label}")
        try:
            record = do_run(wl, deploy, run_no)
        except Exception as exc:  # never let one run abort the matrix
            record = {"workload": wl["id"], "deploy": deploy, "run_no": run_no,
                      "status": "error", "error": f"{type(exc).__name__}: {exc}"}
        path.write_text(json.dumps(record, indent=2))
        print(f"    DONE {label}: status={record.get('status')} rows={record.get('total_rows')} "
              f"dur={record.get('duration_sec')}s wall={record.get('wall_sec')}s "
              f"mem={record.get('peak_memory_mb')}MB cold={record.get('cold_start')}")
        if cooldown and idx < len(plan) - 1:
            print(f"    cooldown {cooldown}s ...")
            time.sleep(cooldown)
    print("Matrix complete.")


if __name__ == "__main__":
    main()
