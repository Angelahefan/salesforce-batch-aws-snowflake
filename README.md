# Salesforce CDC Analytics Pipeline

Local/production flow: Salesforce simulator -> CDC replay checkpoint -> Hive-partitioned Snappy Parquet -> local DuckDB or Amazon S3 -> Snowflake RAW -> dbt staging -> current-state intermediate -> Kimball marts.

## Local end-to-end
```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m pytest -v tests
python run_local_pipeline.py
```
Local mode uses `local_s3/` and `data/warehouse.duckdb`; no AWS, Snowflake, or Terraform is required. Production uses `ingestion/snowflake_loader.py` after `sql/snowflake_raw_setup.sql` has created the storage integration, stage and RAW tables.

## Transformations
- staging: latest event per Salesforce business key using replay_id/system_modstamp
- intermediate: current active records; Opportunity enrichment with Account and line-item totals
- marts: dim_account, dim_contact, dim_date, incremental fct_opportunity, agg_sales_pipeline
