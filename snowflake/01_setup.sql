-- SmogScope on Snowflake (30 day trial, AWS us-east-1).
-- Snowflake reads the curated Parquet snapshots straight from our S3 bucket, loads
-- only files it has not seen before, and keeps a reporting table up to date with a
-- Stream and two Tasks. Replace <ACCOUNT_ID> before running step 2.

-- 1. Cost guardrails first ------------------------------------------------------
USE ROLE ACCOUNTADMIN;

CREATE WAREHOUSE IF NOT EXISTS SMOGSCOPE_WH
  WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE
  COMMENT = 'SmogScope, smallest size, suspends after 60 s idle';

CREATE RESOURCE MONITOR IF NOT EXISTS SMOGSCOPE_MONITOR WITH CREDIT_QUOTA = 10
  FREQUENCY = MONTHLY START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 80 PERCENT DO NOTIFY ON 100 PERCENT DO SUSPEND;
ALTER WAREHOUSE SMOGSCOPE_WH SET RESOURCE_MONITOR = SMOGSCOPE_MONITOR;

CREATE DATABASE IF NOT EXISTS SMOGSCOPE;
CREATE SCHEMA IF NOT EXISTS SMOGSCOPE.STAGING;
CREATE SCHEMA IF NOT EXISTS SMOGSCOPE.REPORTING;
USE WAREHOUSE SMOGSCOPE_WH;
USE DATABASE SMOGSCOPE;

-- 2. Read access to S3 without any keys ------------------------------------------
-- Snowflake assumes a read-only IAM role in our AWS account (made by scripts/snowflake_role.sh).
CREATE STORAGE INTEGRATION IF NOT EXISTS S3_SMOGSCOPE
  TYPE = EXTERNAL_STAGE STORAGE_PROVIDER = 'S3' ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<ACCOUNT_ID>:role/smogscope-snowflake-role'
  STORAGE_AWS_EXTERNAL_ID = 'smogscope-sf-ext-455977'
  STORAGE_ALLOWED_LOCATIONS = ('s3://smogscope-dl-455977/curated/');

-- Copy STORAGE_AWS_IAM_USER_ARN from this into scripts/snowflake_role.sh (the external ID is fixed above)
DESC INTEGRATION S3_SMOGSCOPE;

CREATE FILE FORMAT IF NOT EXISTS STAGING.PARQUET_FMT TYPE = PARQUET;
CREATE STAGE IF NOT EXISTS STAGING.CURATED_STAGE
  URL = 's3://smogscope-dl-455977/curated/city_daily/'
  STORAGE_INTEGRATION = S3_SMOGSCOPE FILE_FORMAT = STAGING.PARQUET_FMT;
