
web: uvicorn dlt_gcp_demo.main_api:app --host 0.0.0.0 --port $PORT --workers 1 --proxy-headers --forwarded-allow-ips='*'
# CLI_ARGS is set at execution time by execute_cloud_run_job.sh
job: dlt-gcp-demo ${CLI_ARGS:-}