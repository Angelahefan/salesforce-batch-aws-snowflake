### Description

### Type of Change
- [ ] Bug fix
- [ ] New feature
- [ ] Breaking change
- [ ] Documentation update
- [ ] Performance improvement
- [ ] Refactoring
- [ ] Configuration change

### Salesforce CDC Impact
- [ ] No ingestion impact
- [ ] Salesforce simulator changed
- [ ] CDC extraction changed
- [ ] Replay checkpoint changed
- [ ] S3 Hive partition or Parquet schema changed
- [ ] Snowflake RAW loader changed
- [ ] dbt transformation changed

### Testing
- [ ] `python -m pytest -v tests` passed
- [ ] CDC rerun produced zero duplicate events
- [ ] INSERT / UPDATE / DELETE tested
- [ ] Checkpoint advanced only after successful storage write
- [ ] Local DuckDB/dbt build passed
- [ ] `dbt compile` passed
- [ ] `dbt build` passed
- [ ] Incremental and full-refresh paths tested
- [ ] Airflow DAG validation passed, if applicable

### Checklist
- [ ] Code follows project style
- [ ] No credentials, Salesforce customer data, local databases, or Parquet outputs committed
- [ ] Documentation and schema contracts updated
- [ ] New and existing tests pass
- [ ] Breaking schema/checkpoint changes include a migration or recovery plan

### Related Issues
Fixes #

### Additional Notes
