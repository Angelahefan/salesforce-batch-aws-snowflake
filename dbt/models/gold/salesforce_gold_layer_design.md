# Salesforce Gold Layer – dbt Models, YAML, Seeds and SCD2 Snapshots

## 1. Purpose and source alignment

This Gold-layer proposal is based on the supplied files:

- **Bronze:** `bronze_sources.yml`
  - Source: `raw` schema
  - Tables: `account`, `contact`, `opportunity`, `opportunity_line_item`
- **Silver:** `salesforce_silver_yml_documentation.md`
  - `stg_salesforce__account`
  - `stg_salesforce__contact`
  - `stg_salesforce__opportunity`
  - `stg_salesforce__opportunity_line_item`

The Gold layer below uses only those four Salesforce entities. It does not assume that Product, User, Campaign, Pricebook, or other Salesforce objects have been ingested.

The Bronze and Silver files list table/model names only. They do not provide column definitions, keys, data types, or business rules. Therefore, the model designs and SQL below are proposed patterns; field references such as `id`, `account_id`, `amount`, and `close_date` must be checked against the actual Silver models before implementation.

## 2. Proposed Gold-layer design

### 2.1 Model inventory

| Gold model | Type | Silver input / other input | Grain and purpose |
|---|---|---|---|
| `dim_account` | Dimension, SCD Type 2 | Account snapshot | One row per account version; preserves account attribute history |
| `dim_contact` | Dimension, SCD Type 2 | Contact snapshot | One row per contact version; preserves contact attribute history |
| `fct_opportunity` | Fact | `stg_salesforce__opportunity` | One row per opportunity in the current-state fact |
| `fct_opportunity_line_item` | Fact | `stg_salesforce__opportunity_line_item` | One row per opportunity line item |
| `dim_opportunity_stage` | Small reference dimension (optional) | Stage mapping seed | Standardised opportunity stage labels and reporting groups |

`dim_opportunity_stage` is optional. It is included to demonstrate a controlled seed-based mapping. Populate it only after confirming the actual Salesforce stage values and the reporting definitions required by the business.

### 2.2 Relationship overview

```text
Bronze raw schema
  raw.account
  raw.contact
  raw.opportunity
  raw.opportunity_line_item
          |
          v
Silver staging models
  stg_salesforce__account
  stg_salesforce__contact
  stg_salesforce__opportunity
  stg_salesforce__opportunity_line_item
          |
          +------------------------------+
          |                              |
          v                              v
SCD2 snapshots                     Gold facts
  account_snapshot                   fct_opportunity
  contact_snapshot                   fct_opportunity_line_item
          |
          v
Gold SCD2 dimensions
  dim_account
  dim_contact

Seed
  opportunity_stage_mapping
          |
          v
  dim_opportunity_stage
          |
          v
  fct_opportunity (stage mapping)
```

The fact tables can join to the SCD2 dimensions using the business key plus the fact's event/effective date, so that a fact is associated with the dimension version valid at that point in time. Confirm the required date and key columns before writing these joins.

## 3. Suggested project structure

```text
models/
  gold/
    dimensions/
      dim_account.sql
      dim_contact.sql
      dim_opportunity_stage.sql
    facts/
      fct_opportunity.sql
      fct_opportunity_line_item.sql
    gold_models.yml

seeds/
  opportunity_stage_mapping.csv

snapshots/
  salesforce_account_snapshot.sql
  salesforce_contact_snapshot.sql
```

Keep the existing Bronze source YAML and Silver model YAML in their current project locations. The structure above is a suggested layout, not a claim about the existing repository structure.

## 4. SCD Type 2 snapshots

Use dbt snapshots to detect changes to the selected Silver records and preserve historical versions. The examples use the `check` strategy because the supplied files do not confirm that a reliable `updated_at` column exists.

### 4.1 `snapshots/salesforce_account_snapshot.sql`

```sql
{% snapshot salesforce_account_snapshot %}

{{
    config(
        target_schema='snapshots',
        unique_key='id',
        strategy='check',
        check_cols='all',
        invalidate_hard_deletes=True
    )
}}

select *
from {{ ref('stg_salesforce__account') }}

{% endsnapshot %}
```

### 4.2 `snapshots/salesforce_contact_snapshot.sql`

```sql
{% snapshot salesforce_contact_snapshot %}

{{
    config(
        target_schema='snapshots',
        unique_key='id',
        strategy='check',
        check_cols='all',
        invalidate_hard_deletes=True
    )
}}

select *
from {{ ref('stg_salesforce__contact') }}

{% endsnapshot %}
```

**Important snapshot configuration notes**

- The examples assume `id` is the stable, unique Salesforce record key. Verify this in the actual Silver models.
- `check_cols='all'` is a simple starting point. In production, consider listing only the business attributes whose changes should create a new version. Avoid tracking volatile ingestion metadata if it should not create new dimension versions.
- `invalidate_hard_deletes=True` invalidates a snapshot record when a source row disappears, where supported by the adapter and dbt version. Confirm the required delete-handling behaviour before using it.
- If Silver has a trustworthy `updated_at` field, a `timestamp` strategy may be preferable. Do not use it until the field's existence, semantics, and reliability have been verified.
- A snapshot creates SCD2 metadata such as `dbt_valid_from` and `dbt_valid_to`. A current version commonly has a null `dbt_valid_to`.
- Run snapshots on a schedule frequent enough for the required history resolution. A snapshot cannot recover intermediate changes that occurred between runs.

### 4.3 Run snapshots

```bash
dbt snapshot
```

Run this after the relevant Silver models have been built and before rebuilding the Gold dimensions that read the snapshot tables.

## 5. Gold dimension models

The dimensions below retain snapshot validity columns. They are therefore historical SCD2 dimensions, not just current-state tables.

### 5.1 `models/gold/dimensions/dim_account.sql`

```sql
select
    id as account_id,
    *,
    dbt_valid_from,
    dbt_valid_to,
    case
        when dbt_valid_to is null then true
        else false
    end as is_current
from {{ ref('salesforce_account_snapshot') }}
```

Before production use, replace `*` with an explicit list of approved account attributes. Avoid selecting `id` twice if the explicit column list is used.

### 5.2 `models/gold/dimensions/dim_contact.sql`

```sql
select
    id as contact_id,
    *,
    dbt_valid_from,
    dbt_valid_to,
    case
        when dbt_valid_to is null then true
        else false
    end as is_current
from {{ ref('salesforce_contact_snapshot') }}
```

As with `dim_account`, use an explicit column list in the production model and avoid duplicate columns.

### 5.3 SCD2 dimension key design

The Salesforce `id` is the **business key**. It is not, by itself, a unique key across all historical versions of an SCD2 dimension.

For a production dimensional model, create a surrogate key for each version, for example with a dbt-utils surrogate-key expression over the business key and `dbt_valid_from`:

```sql
{{ dbt_utils.generate_surrogate_key(['id', 'dbt_valid_from']) }} as account_sk
```

For `dim_contact`, use the equivalent expression with the contact business key. This requires the `dbt_utils` package to be installed. Alternatively, implement a project-standard surrogate-key macro.

The fact models should use the dimension surrogate key for the version valid at the fact's relevant date. Do not join a historical fact to `is_current = true` if the requirement is to report historical attributes as they were at the time.

## 6. Gold fact models

These are starter patterns only. Confirm the actual columns and the intended grain before implementation.

### 6.1 `models/gold/facts/fct_opportunity.sql`

**Proposed grain:** one row per Salesforce opportunity in the current Silver state.

```sql
select
    id as opportunity_id,
    account_id,
    name as opportunity_name,
    stage_name,
    amount,
    close_date,
    is_closed,
    is_won,
    created_date,
    last_modified_date
from {{ ref('stg_salesforce__opportunity') }}
```

The selected fields are common Salesforce Opportunity field names, but their presence in this project is not confirmed by the supplied YAML. Remove, rename, or add fields to match the actual Silver model.

If the reporting requirement is to analyse historical opportunity states, define that as a separate historical fact design using an appropriate opportunity snapshot. Do not silently treat a current-state fact as a historical fact.

### 6.2 `models/gold/facts/fct_opportunity_line_item.sql`

**Proposed grain:** one row per Salesforce opportunity line item.

```sql
select
    id as opportunity_line_item_id,
    opportunity_id,
    quantity,
    unit_price,
    total_price,
    service_date
from {{ ref('stg_salesforce__opportunity_line_item') }}
```

These are candidate Salesforce field names, not confirmed columns. In particular, product attributes cannot be modelled as a `dim_product` from the supplied Bronze sources because no Product or PricebookEntry source is declared.

### 6.3 Fact-to-dimension joins

After confirming the required date columns and surrogate keys, enrich facts with the matching SCD2 dimension version. The general temporal join pattern is:

```sql
fact.account_id = dim.account_id
and fact.fact_effective_timestamp >= dim.dbt_valid_from
and (
    fact.fact_effective_timestamp < dim.dbt_valid_to
    or dim.dbt_valid_to is null
)
```

Use the correct business event timestamp for the fact and the correct timestamp data types for the adapter. If the fact has no suitable timestamp, define the business rule for choosing the dimension version before implementing the join.

## 7. Seed file

A seed is appropriate for small, controlled reference data such as business-approved stage mappings. It should not be used as a substitute for ingesting Salesforce transactional tables.

### 7.1 `seeds/opportunity_stage_mapping.csv`

```csv
source_stage,standard_stage,stage_group,is_closed,is_won
```

The file intentionally contains only the header. Add rows after checking the actual `stage_name` values and agreeing the reporting groups with the business. Do not assume stage values or map them without approval.

### 7.2 Seed model: `models/gold/dimensions/dim_opportunity_stage.sql`

```sql
select
    source_stage,
    standard_stage,
    stage_group,
    is_closed,
    is_won
from {{ ref('opportunity_stage_mapping') }}
```

### 7.3 Use the seed in `fct_opportunity`

Once the seed is populated and the source stage values have been validated, join it to the opportunity model:

```sql
left join {{ ref('dim_opportunity_stage') }} as stage
    on opportunity.stage_name = stage.source_stage
```

Add the standardised stage fields to the fact's select list. Decide how unmatched source values should be handled and test for them.

### 7.4 Seed configuration

An optional project-level configuration in `dbt_project.yml` is:

```yaml
seeds:
  your_project_name:
    opportunity_stage_mapping:
      +schema: gold
      +quote_columns: false
```

Replace `your_project_name` with the actual dbt project name. Check whether the project already configures seed schemas before adding this block.

Run:

```bash
dbt seed --select opportunity_stage_mapping
```

## 8. Gold model YAML

Save as `models/gold/gold_models.yml`.

```yaml
version: 2

models:
  - name: dim_account
    description: "SCD Type 2 account dimension built from the Salesforce account snapshot."
    columns:
      - name: account_id
        description: "Salesforce account business key. Expected to repeat across historical versions."

  - name: dim_contact
    description: "SCD Type 2 contact dimension built from the Salesforce contact snapshot."
    columns:
      - name: contact_id
        description: "Salesforce contact business key. Expected to repeat across historical versions."

  - name: dim_opportunity_stage
    description: "Reference dimension containing business-approved opportunity stage mappings."

  - name: fct_opportunity
    description: "Current-state opportunity fact with one row per Salesforce opportunity."

  - name: fct_opportunity_line_item
    description: "Opportunity line item fact with one row per Salesforce opportunity line item."
```

Add `unique` tests only to columns or combinations that are genuinely unique at the model's declared grain. For SCD2 dimensions, the business key alone is not unique; test a surrogate key or the combination of business key and version start timestamp instead.

## 9. Snapshot YAML documentation

dbt snapshot documentation can be included in a YAML file supported by the dbt version used by the project. For example, where the project's dbt version supports snapshot properties in YAML:

```yaml
version: 2

snapshots:
  - name: salesforce_account_snapshot
    description: "SCD Type 2 history of Salesforce account records."

  - name: salesforce_contact_snapshot
    description: "SCD Type 2 history of Salesforce contact records."
```

Check the dbt version and its snapshot YAML schema before adding this file. The snapshot SQL configuration remains the executable definition of the snapshot strategy.

## 10. Recommended execution order

For a normal scheduled run:

```bash
# 1. Build Silver staging models
dbt build --select stg_salesforce__

# 2. Load the approved reference seed
dbt seed --select opportunity_stage_mapping

# 3. Capture changes in the SCD2 snapshots
dbt snapshot

# 4. Build Gold dimensions and facts
dbt build --select dim_account dim_contact dim_opportunity_stage fct_opportunity fct_opportunity_line_item
```

The order can be orchestrated in Airflow or another scheduler. In a production workflow, ensure the snapshot step completes successfully before rebuilding dimensions that depend on its output.

## 11. Validation checklist

- [ ] Confirm the actual column names and data types in all four Silver models.
- [ ] Confirm the Salesforce business keys, especially `id`, are present and stable.
- [ ] Confirm which account/contact attributes should trigger a new SCD2 version.
- [ ] Decide whether `check` or `timestamp` is the correct snapshot strategy.
- [ ] Confirm hard-delete handling and snapshot run frequency.
- [ ] Add surrogate keys to SCD2 dimensions.
- [ ] Confirm the grain and measures of both fact tables.
- [ ] Confirm how facts resolve the correct historical dimension version.
- [ ] Populate the stage seed using real source values and approved business mappings.
- [ ] Add dbt tests for uniqueness, not-null constraints, relationships, and unmapped stage values where appropriate.
- [ ] Run `dbt parse`, then the relevant `dbt build`, `dbt seed`, and `dbt snapshot` commands in the project's configured environment.

## 12. Design boundaries

This document is a proposed Gold-layer design derived from the table/model inventory in the supplied Bronze and Silver files. It is not a schema-verified implementation. In particular:

- No source columns or primary keys are defined in the supplied YAML files.
- The candidate Salesforce field names in the SQL examples must be checked before use.
- No Product dimension is included because the Bronze source list contains no Product object.
- No Date dimension is included because the supplied files do not define a date-generation approach.
- The stage mapping seed has no data rows until real stage values and business mappings are supplied.
- The SCD2 examples track Account and Contact history. Add further snapshots only after deciding which additional entities require historical tracking.
