-- Generic setup for Credit Fraud Pipeline Project

-- Database & Schemas
CREATE OR REPLACE DATABASE CREDIT_FRAUD;
USE DATABASE CREDIT_FRAUD;
CREATE OR REPLACE SCHEMA CREDIT_FRAUD.RAW;
CREATE OR REPLACE SCHEMA CREDIT_FRAUD.PROD;
CREATE OR REPLACE SCHEMA CREDIT_FRAUD.LOGS;

-- S3 Storage Integration Initiation
CREATE OR REPLACE STORAGE INTEGRATION s3_integration
 TYPE = EXTERNAL_STAGE
 STORAGE_PROVIDER = S3
 ENABLED = TRUE
 STORAGE_AWS_ROLE_ARN = '<aws-role-arn>'
 STORAGE_ALLOWED_LOCATIONS = ('s3://credit-fraud-pipeline-bucket/');

-- Stages (One for each type of data we will receive)
CREATE OR REPLACE STAGE cards_stage
  STORAGE_INTEGRATION = s3_integration
  URL = 's3://credit-fraud-pipeline-bucket/cards/'
  FILE_FORMAT = (TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '"');

CREATE OR REPLACE STAGE customers_stage
  STORAGE_INTEGRATION = s3_integration
  URL = 's3://credit-fraud-pipeline-bucket/customers/'
  FILE_FORMAT = (TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '"');

CREATE OR REPLACE STAGE transactions_stage
  STORAGE_INTEGRATION = s3_integration
  URL = 's3://credit-fraud-pipeline-bucket/transactions/'
  FILE_FORMAT = (TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '"');

-- UDF for currency field standardization
CREATE OR REPLACE FUNCTION credit_fraud.public.clean_currency(val STRING)
RETURNS NUMBER(12,2)
LANGUAGE SQL
AS
$$
  CASE WHEN val IS NULL THEN NULL
       ELSE TRY_TO_NUMBER(REGEXP_REPLACE(val, '[^0-9.-]', '')) END
$$;

-- UDF for extracting month from date STRINGS
CREATE OR REPLACE FUNCTION credit_fraud.public.parse_expiry_month(expires STRING)
RETURNS NUMBER(2,0)
LANGUAGE SQL
AS
$$
  TRY_TO_NUMBER(SPLIT_PART(TRIM(expires), '/', 1))
$$;

-- UDF for extracting year from date STRINGS
CREATE OR REPLACE FUNCTION credit_fraud.public.parse_expiry_year(expires STRING)
RETURNS NUMBER(4,0)
LANGUAGE SQL
AS
$$
  TRY_TO_NUMBER(SPLIT_PART(TRIM(expires), '/', 2))
$$;

-- UDF for NUMBER standardization
CREATE OR REPLACE FUNCTION credit_fraud.public.digits_only(s STRING)
RETURNS STRING
LANGUAGE SQL
AS
$$
  REGEXP_REPLACE(COALESCE(s,''), '[^0-9]', '')
$$;