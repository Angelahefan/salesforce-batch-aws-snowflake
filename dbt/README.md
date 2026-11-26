# Sales dbt project: minimal update of the original files

The original SQL structure and naming are retained as far as practical. Added items:
- Bronze views with operational metadata
- Timestamp preservation in staging
- dbt_utils surrogate keys in dimensions and facts
- Incremental fact models with merge, unique_key and on_schema_change='fail'
- Dimension post-hooks calling apply_pii_mask
- Separate Bronze, staging-view, Silver-core and Gold YAML properties
- Seeds, status mapping join, relationship and accepted-value tests
- Timestamp and check snapshot strategies
- Gold marts

Run: dbt deps, dbt seed, dbt snapshot, dbt build.

Important: the supplied raw files do not contain all loader metadata. Bronze therefore generates _batch_id and load timestamps using the dbt invocation. In production, the ingestion job should populate source file/object name, source extraction timestamp, ingestion timestamp and batch ID before dbt executes.
