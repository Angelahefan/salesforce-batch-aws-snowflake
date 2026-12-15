# Lambda runner packaging

`runner.py` is invoked by MWAA Serverless tasks (see
`docs/mwaa-serverless.md`). It runs **outside any VPC** — no NAT gateway.

Package (from repo root):

```bash
mkdir -p build/lambda
cp -r lambda/runner.py dags ingestion bootstrap salesforce_simulator build/lambda/
pip install pyarrow --platform manylinux2014_aarch64 --only-binary=:all: --python-version 3.12 -t build/lambda/  # arm64; boto3 is in the Lambda runtime
cd build/lambda && zip -r ../salesforce-cdc-runner.zip . && cd ../..
```

Notes / verify in account:
- `dbt` step needs dbt-core + adapter in the package (large); if the zip
  exceeds Lambda limits, run dbt in an on-demand ECS Fargate task with
  public IP instead — still no NAT.
- Simulator SQLite state persists in S3: when `STORAGE_BACKEND=s3`,
  `runner.py` downloads `salesforce-cdc/state/simulator/simulator.db`
  to `SIMULATOR_DB_PATH` (default `/tmp/simulator.db`) before
  simulate/prepare/extract/bootstrap/daily steps and uploads it back
  after success via conditional put (IfMatch/IfNoneMatch); a failed
  step never overwrites stored state.
- Env vars: `STORAGE_BACKEND=s3`, `S3_RAW_BUCKET=angela-salesforce-cdc`,
  `CDC_PREFIX=salesforce-cdc`, `INITIAL_LOAD_CUTOFF=2026-06-01T00:00:00Z`,
  `SIMULATOR_DB_PATH=/tmp/simulator.db`. Do NOT set `AWS_REGION` —
  Lambda reserves it and rejects the save; the runtime supplies the
  function's region automatically.
  Handler: `runner.handler`. Secrets via Lambda env / Secrets Manager only.
- EventBridge Scheduler fallback (if MWAA Serverless is unavailable on
  the account plan): schedule `cron(0 2 * * ? *)` in UTC, target this
  Lambda, payload
  `{"step": "daily", "logical_date": "<aws.scheduler.scheduled-time>"}`.
  The runner normalizes the timestamp to its UTC date. Note this loses
  Airflow catchup: a missed day does not auto-replay (run that date
  manually), unlike the MWAA DAG's catchup=true.
