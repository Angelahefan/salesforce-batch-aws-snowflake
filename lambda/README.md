# Lambda runner packaging

`runner.py` is invoked by MWAA Serverless tasks (see
`docs/mwaa-serverless.md`). It runs **outside any VPC** — no NAT gateway.

Package (from repo root):

```bash
mkdir -p build/lambda
cp -r lambda/runner.py dags ingestion bootstrap salesforce_simulator build/lambda/
pip install pyarrow -t build/lambda/   # boto3 is in the Lambda runtime
cd build/lambda && zip -r ../salesforce-cdc-runner.zip . && cd ../..
```

Notes / verify in account:
- `dbt` step needs dbt-core + adapter in the package (large); if the zip
  exceeds Lambda limits, run dbt in an on-demand ECS Fargate task with
  public IP instead — still no NAT.
- Simulator SQLite state must persist between invocations: sync
  `state/simulator.db` to/from S3 (`salesforce-cdc/state/simulator/`)
  around the simulate step, or move state to the storage adapter.
  Phase 3 local code keeps the file path env-configurable for this.
- Env vars: `STORAGE_BACKEND=s3`, `S3_RAW_BUCKET`, `CDC_PREFIX`,
  `INITIAL_LOAD_CUTOFF`. Secrets via Lambda env / Secrets Manager only.
