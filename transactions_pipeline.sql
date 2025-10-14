-- Transactions pipeline: RAW ingest -> validate stage -> PROD load (+ error logging)
-- I keep RAW fully lenient (all strings), validate in-stage, and enforce types only in PROD.
-- Error table mirrors RAW so bad payloads never fail to write; I add reason + timestamp for auditing.

USE DATABASE CREDIT_FRAUD;
USE SCHEMA RAW;

-- Helper: currency parser (parse only; validation happens in the stage)
CREATE SCHEMA IF NOT EXISTS UTIL;
CREATE OR REPLACE FUNCTION UTIL.PARSE_DOLLAR(raw_amount STRING)
RETURNS NUMBER(38,2)
LANGUAGE SQL
AS
$$
  TRY_CAST(
    REPLACE(
      REPLACE(
        REPLACE(
          REPLACE(raw_amount,'$',''),
        ',',''),
      ')',''),
    '(','')
  AS NUMBER(38,2))
$$;

-- 1) RAW table (transient). Matches the incoming CSV exactly.
CREATE OR REPLACE TRANSIENT TABLE CREDIT_FRAUD.RAW.RAW_TRANSACTIONS (
    id              STRING,
    date            STRING,
    client_id       STRING,
    card_id         STRING,
    amount          STRING,
    use_chip        STRING,
    merchant_id     STRING,
    merchant_city   STRING,
    merchant_state  STRING,
    zip             STRING,
    mcc_code        STRING,
    errors          STRING
);

-- 2) Snowpipe to land CSVs into RAW. The external stage @transactions_stage must exist.
CREATE OR REPLACE PIPE CREDIT_FRAUD.PUBLIC.PIPE_RAW_TRANSACTIONS
AUTO_INGEST = TRUE
AS
COPY INTO CREDIT_FRAUD.RAW.RAW_TRANSACTIONS
FROM @transactions_stage
FILE_FORMAT = (TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1)
ON_ERROR = CONTINUE;

-- 3) PROD table. Enforce all business rules here; split the timestamp into date/time.
CREATE OR REPLACE TABLE CREDIT_FRAUD.PROD.TRANSACTIONS (
    transaction_id         NUMBER(7,0),       -- from id
    user_id                NUMBER(4,0),       -- from client_id
    card_id                NUMBER(4,0),
    transaction_date       DATE,              -- from date
    transaction_time       TIME(0),           -- from date
    transaction_amount_usd NUMBER(12,2),      -- parsed amount
    transaction_type       VARCHAR(30),       -- from use_chip
    merchant_id            NUMBER(6,0),
    merchant_city          VARCHAR(30),
    merchant_state         VARCHAR(2),
    zip                    NUMBER(7,0),
    mcc_code               NUMBER(4,0),
    errors                 VARCHAR(50),
    loaded_at              TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 4) Error log. Keep all columns as strings for resilience; add reason + timestamp.
CREATE OR REPLACE TRANSIENT TABLE CREDIT_FRAUD.LOGS.TRANSACTION_ERRORS (
    id              STRING,
    date            STRING,
    client_id       STRING,
    card_id         STRING,
    amount          STRING,
    use_chip        STRING,
    merchant_id     STRING,
    merchant_city   STRING,
    merchant_state  STRING,
    zip             STRING,
    mcc_code        STRING,
    errors          STRING,
    error_reason    STRING,
    error_time_est  TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 5) Transformation process. Validates in a temp stage table, logs errors, inserts clean rows.
CREATE OR REPLACE PROCEDURE CREDIT_FRAUD.PUBLIC.PROCESS_TRANSACTIONS()
RETURNS STRING
LANGUAGE SQL
AS
$$
DECLARE
    v_inserted   INT;
    v_rejected   INT;
    v_duplicates INT;
BEGIN
    -- Stage & validate
    CREATE OR REPLACE TEMPORARY TABLE stg_transactions AS
    SELECT
        r.id,
        r.date,
        r.client_id,
        r.card_id,
        r.amount,
        r.use_chip,
        r.merchant_id,
        r.merchant_city,
        r.merchant_state,
        r.zip,
        r.mcc_code,
        r.errors,

        -- Parsed/typed
        TRY_TO_TIMESTAMP_NTZ(r.date)                 AS ts_parsed,
        TRY_CAST(r.id AS NUMBER(7,0))                AS id_num,
        TRY_CAST(r.client_id AS NUMBER(4,0))         AS client_num,
        TRY_CAST(r.card_id AS NUMBER(4,0))           AS card_num,
        TRY_CAST(r.merchant_id AS NUMBER(6,0))       AS merchant_num,
        TRY_CAST(r.zip AS NUMBER(7,0))               AS zip_num,
        TRY_CAST(r.mcc_code AS NUMBER(4,0))          AS mcc_num,
        clean_currency(r.amount)                     AS amt_num,

        CASE
            -- Missing (treat empty strings as missing as well)
            WHEN NULLIF(r.id,'') IS NULL OR NULLIF(r.client_id,'') IS NULL OR NULLIF(r.card_id,'') IS NULL OR
                 NULLIF(r.date,'') IS NULL OR NULLIF(r.amount,'') IS NULL OR
                 NULLIF(r.merchant_id,'') IS NULL OR NULLIF(r.merchant_city,'') IS NULL OR
                 NULLIF(r.merchant_state,'') IS NULL OR NULLIF(r.zip,'') IS NULL OR NULLIF(r.mcc_code,'') IS NULL
            THEN 'MISSING_REQUIRED_FIELDS'

            -- Raw-format/length checks
            WHEN NOT REGEXP_LIKE(r.id,'^[0-9]+$') THEN 'NON_NUMERIC_TRANSACTION_ID'
            WHEN LENGTH(r.id) <> 7 THEN 'INVALID_TRANSACTION_ID_LENGTH'
            WHEN NOT REGEXP_LIKE(r.client_id,'^[0-9]+$') THEN 'NON_NUMERIC_USER_ID'
            WHEN LENGTH(r.client_id) > 4 THEN 'INVALID_USER_ID_LENGTH'
            WHEN NOT REGEXP_LIKE(r.card_id,'^[0-9]+$') THEN 'NON_NUMERIC_CARD_ID'
            WHEN LENGTH(r.card_id) > 4 THEN 'INVALID_CARD_ID_LENGTH'
            WHEN NOT REGEXP_LIKE(r.merchant_id,'^[0-9]+$') THEN 'NON_NUMERIC_MERCHANT_ID'
            WHEN LENGTH(r.merchant_id) > 6 THEN 'INVALID_MERCHANT_ID_LENGTH'
            WHEN NOT REGEXP_LIKE(r.mcc_code,'^[0-9]+$') THEN 'NON_NUMERIC_MCC_CODE'
            WHEN LENGTH(r.mcc_code) <> 4 THEN 'INVALID_MCC_LENGTH'
            WHEN LENGTH(r.zip) < 4 OR LENGTH(r.zip) > 7 THEN 'INVALID_ZIP_LENGTH'
            WHEN NOT REGEXP_LIKE(r.merchant_state,'^[A-Za-z]{2}$') THEN 'INVALID_STATE_CODE'

            -- Parsed sanity checks
            WHEN ts_parsed IS NULL THEN 'INVALID_TIMESTAMP'
            WHEN ts_parsed > CURRENT_TIMESTAMP THEN 'FUTURE_TIMESTAMP'
            WHEN amt_num IS NULL THEN 'INVALID_AMOUNT_FORMAT'
            WHEN amt_num <= 0 THEN 'NON_POSITIVE_AMOUNT'
            WHEN id_num IS NULL OR id_num <= 0 THEN 'INVALID_TRANSACTION_ID'
            WHEN client_num IS NULL OR client_num <= 0 THEN 'INVALID_USER_ID'
            WHEN card_num IS NULL OR card_num <= 0 THEN 'INVALID_CARD_ID'
            WHEN merchant_num IS NULL OR merchant_num <= 0 THEN 'INVALID_MERCHANT_ID'
            WHEN zip_num IS NULL OR zip_num <= 0 THEN 'INVALID_ZIP'
            WHEN mcc_num IS NULL OR mcc_num <= 0 THEN 'INVALID_MCC_CODE'
            ELSE NULL
        END AS error_reason
    FROM CREDIT_FRAUD.RAW.RAW_TRANSACTIONS r;

    -- Buckets of valid and invalid rows. I used temp tables since its only required during the transformation.
    CREATE OR REPLACE TEMPORARY TABLE valid_rows AS
    SELECT s.*
    FROM stg_transactions s
    LEFT JOIN CREDIT_FRAUD.PROD.TRANSACTIONS t
      ON s.id_num = t.transaction_id
    WHERE s.error_reason IS NULL
      AND t.transaction_id IS NULL;

    CREATE OR REPLACE TEMPORARY TABLE invalid_rows AS
    SELECT s.*
    FROM stg_transactions s
    LEFT JOIN CREDIT_FRAUD.PROD.TRANSACTIONS t
      ON s.id_num = t.transaction_id
    WHERE s.error_reason IS NOT NULL
       OR t.transaction_id IS NOT NULL;

    CREATE OR REPLACE TEMPORARY TABLE duplicate_rows AS
    SELECT *
    FROM invalid_rows
    WHERE error_reason IS NULL; -- valid record but already present

    -- Load PROD
    INSERT INTO CREDIT_FRAUD.PROD.TRANSACTIONS (
        transaction_id, user_id, card_id,
        transaction_date, transaction_time, transaction_amount_usd,
        transaction_type, merchant_id, merchant_city, merchant_state,
        zip, mcc_code, errors
    )
    SELECT
        id_num,
        client_num,
        card_num,
        CAST(ts_parsed AS DATE),
        CAST(ts_parsed AS TIME),
        amt_num,
        use_chip,
        merchant_num,
        merchant_city,
        UPPER(merchant_state),
        zip_num,
        mcc_num,
        errors
    FROM valid_rows;
    LET v_inserted := SQLROWCOUNT;

    -- Log errors (raw values + reason)
    INSERT INTO CREDIT_FRAUD.LOGS.TRANSACTION_ERRORS (
        id, date, client_id, card_id, amount, use_chip,
        merchant_id, merchant_city, merchant_state,
        zip, mcc_code, errors, error_reason
    )
    SELECT
        id, date, client_id, card_id, amount, use_chip,
        merchant_id, merchant_city, merchant_state,
        zip, mcc_code, errors, error_reason
    FROM invalid_rows
    WHERE error_reason IS NOT NULL;
    LET v_rejected := SQLROWCOUNT;

    -- Duplicates metric
    SELECT COUNT(*) INTO v_duplicates FROM duplicate_rows;

    RETURN 'Inserted: ' || v_inserted || ', Rejected: ' || v_rejected || ', Duplicate: ' || v_duplicates;
END;
$$;

-- 6) Task to run the process every 6 hours on the hour.
-- I prefer UTC for scheduling so it’s deterministic regardless of region settings.
CREATE OR REPLACE TASK CREDIT_FRAUD.PUBLIC.TASK_PROCESS_TRANSACTIONS
  WAREHOUSE = COMPUTE_WH
  SCHEDULE  = 'USING CRON 0 */6 * * * UTC'
AS
  CALL CREDIT_FRAUD.TRANSFORMS.PROCESS_TRANSACTIONS();
