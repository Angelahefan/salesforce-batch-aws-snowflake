use database SALESFORCE_ANALYTICS_DB;
create schema if not exists RAW;
use schema RAW;
create or replace file format SALESFORCE_PARQUET_FORMAT type=parquet;
-- Create this storage integration with the IAM role provisioned for Snowflake.
-- Replace placeholders before execution.
create storage integration if not exists SALESFORCE_S3_INTEGRATION type=external_stage storage_provider=s3 enabled=true storage_aws_role_arn='<SNOWFLAKE_S3_ROLE_ARN>' storage_allowed_locations=('s3://<RAW_BUCKET>/raw/salesforce/');
create stage if not exists SALESFORCE_RAW_STAGE url='s3://<RAW_BUCKET>/raw/salesforce/' storage_integration=SALESFORCE_S3_INTEGRATION file_format=SALESFORCE_PARQUET_FORMAT;
create table if not exists ACCOUNT_CDC(account_id string,account_name string,industry string,billing_country string,annual_revenue float,system_modstamp timestamp_tz,is_deleted boolean,replay_id number,object_name string,record_id string,change_type string,event_time timestamp_tz,ingested_at timestamp_tz);
create table if not exists CONTACT_CDC(contact_id string,account_id string,first_name string,last_name string,email string,title string,system_modstamp timestamp_tz,is_deleted boolean,replay_id number,object_name string,record_id string,change_type string,event_time timestamp_tz,ingested_at timestamp_tz);
create table if not exists OPPORTUNITY_CDC(opportunity_id string,account_id string,owner_id string,opportunity_name string,stage_name string,amount float,probability float,close_date date,is_closed boolean,is_won boolean,system_modstamp timestamp_tz,is_deleted boolean,replay_id number,object_name string,record_id string,change_type string,event_time timestamp_tz,ingested_at timestamp_tz);
create table if not exists OPPORTUNITY_LINE_ITEM_CDC(opportunity_line_item_id string,opportunity_id string,product_name string,quantity float,unit_price float,total_price float,system_modstamp timestamp_tz,is_deleted boolean,replay_id number,object_name string,record_id string,change_type string,event_time timestamp_tz,ingested_at timestamp_tz);

create table if not exists LOAD_AUDIT(
  batch_id string, object_name string, load_ts timestamp_ltz, status string,
  rows_parsed number, rows_loaded number, errors_seen number, first_error string
);
