-- Customers pipeline: raw ingest -> validate stage -> prod upsert (+ error logging)
-- Raw layer is deliberately loose (all strings). Validation logic lives in the proc.
-- Prod enforces proper types, and errors are logged with the raw payload plus reason.

USE DATABASE CREDIT_FRAUD;
USE SCHEMA RAW;

-- 1) Raw customers table. Mirrors incoming CSV as-is.
CREATE OR REPLACE TRANSIENT TABLE CREDIT_FRAUD.RAW.RAW_CUSTOMERS (
    id                STRING,
    current_age       STRING,
    retirement_age    STRING,
    birth_year        STRING,
    birth_month       STRING,
    gender            STRING,
    address           STRING,
    latitude          STRING,
    longitude         STRING,
    per_capita_income STRING,
    yearly_income     STRING,
    total_debt        STRING,
    credit_score      STRING,
    num_credit_cards  STRING
);

-- 2) Pipe to auto-load CSVs into raw. Stage @customers_stage should be defined separately.
CREATE OR REPLACE PIPE CREDIT_FRAUD.PUBLIC.PIPE_RAW_CUSTOMERS
AUTO_INGEST = TRUE
AS
COPY INTO CREDIT_FRAUD.RAW.RAW_CUSTOMERS
FROM @customers_stage
FILE_FORMAT = (TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1)
ON_ERROR = CONTINUE;

-- 3) Prod table. Strong typing is enforced here.
CREATE OR REPLACE TABLE CREDIT_FRAUD.PROD.CUSTOMERS (
    customer_id       NUMBER(4,0),
    current_age       NUMBER(3,0),
    retirement_age    NUMBER(2,0),
    birth_year        NUMBER(4,0),
    birth_month       NUMBER(2,0),
    gender            VARCHAR(20),
    address           VARCHAR(100),
    latitude          FLOAT,
    longitude         FLOAT,
    per_capita_income NUMBER(12,0),
    yearly_income     NUMBER(12,0),
    total_debt        NUMBER(12,0),
    credit_score      NUMBER(3,0),
    num_credit_cards  NUMBER(1,0),
    loaded_at         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 4) Error log table. Store raw fields and reason for traceability.
CREATE OR REPLACE TRANSIENT TABLE CREDIT_FRAUD.LOGS.CUSTOMER_ERRORS (
    id                STRING,
    current_age       STRING,
    retirement_age    STRING,
    birth_year        STRING,
    birth_month       STRING,
    gender            STRING,
    address           STRING,
    latitude          STRING,
    longitude         STRING,
    per_capita_income STRING,
    yearly_income     STRING,
    total_debt        STRING,
    credit_score      STRING,
    num_credit_cards  STRING,
    error_reason      STRING,
    error_time_est    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 5) Transformation procedure. Validates staged data, logs errors, upserts good rows.
CREATE OR REPLACE PROCEDURE CREDIT_FRAUD.PUBLIC.PROCESS_CUSTOMERS()
RETURNS STRING
LANGUAGE SQL
AS
$$
DECLARE
    v_upserted INT;
    v_rejected INT;
BEGIN
    CREATE OR REPLACE TEMPORARY TABLE stg_customers AS
    SELECT
        r.*,
        TRY_CAST(r.id AS NUMBER(4,0))               AS id_num,
        TRY_CAST(r.current_age AS NUMBER(3,0))      AS age_num,
        TRY_CAST(r.retirement_age AS NUMBER(2,0))   AS ret_age_num,
        TRY_CAST(r.birth_year AS NUMBER(4,0))       AS birth_year_num,
        TRY_CAST(r.birth_month AS NUMBER(2,0))      AS birth_month_num,
        TRY_CAST(r.latitude AS FLOAT)               AS lat_num,
        TRY_CAST(r.longitude AS FLOAT)              AS lon_num,
        clean_currency(r.per_capita_income)         AS pci_num,
        clean_currency(r.yearly_income)             AS yi_num,
        clean_currency(r.total_debt)                AS debt_num,
        TRY_CAST(r.credit_score AS NUMBER(3,0))     AS cs_num,
        TRY_CAST(r.num_credit_cards AS NUMBER(1,0)) AS cards_num,

        CASE
            WHEN NULLIF(r.id,'') IS NULL OR NULLIF(r.current_age,'') IS NULL OR
                 NULLIF(r.birth_year,'') IS NULL OR NULLIF(r.birth_month,'') IS NULL OR
                 NULLIF(r.gender,'') IS NULL OR NULLIF(r.address,'') IS NULL OR
                 NULLIF(r.per_capita_income,'') IS NULL OR NULLIF(r.yearly_income,'') IS NULL OR
                 NULLIF(r.total_debt,'') IS NULL OR NULLIF(r.credit_score,'') IS NULL OR
                 NULLIF(r.num_credit_cards,'') IS NULL
            THEN 'MISSING_REQUIRED_FIELDS'
            WHEN age_num < 18 OR age_num > 110 THEN 'INVALID_CURRENT_AGE'
            WHEN ret_age_num < 40 OR ret_age_num > 80 THEN 'INVALID_RETIREMENT_AGE'
            WHEN birth_year_num < 1915 OR birth_year_num > 2010 THEN 'INVALID_BIRTH_YEAR'
            WHEN birth_month_num < 1 OR birth_month_num > 12 THEN 'INVALID_BIRTH_MONTH'
            WHEN cs_num < 300 OR cs_num > 850 THEN 'INVALID_CREDIT_SCORE'
            WHEN cards_num < 0 OR cards_num > 9 THEN 'INVALID_CARD_COUNT'
            WHEN lat_num < -90 OR lat_num > 90 THEN 'LATITUDE_OUT_OF_BOUNDS'
            WHEN lon_num < -180 OR lon_num > 180 THEN 'LONGITUDE_OUT_OF_BOUNDS'
            WHEN LENGTH(r.id) > 4 THEN 'ID_TOO_LONG'
            ELSE NULL
        END AS error_reason
    FROM CREDIT_FRAUD.RAW.RAW_CUSTOMERS r;

    CREATE OR REPLACE TEMPORARY TABLE valid_rows AS
    SELECT * FROM stg_customers WHERE error_reason IS NULL;

    CREATE OR REPLACE TEMPORARY TABLE invalid_rows AS
    SELECT * FROM stg_customers WHERE error_reason IS NOT NULL;

    INSERT INTO CREDIT_FRAUD.LOGS.CUSTOMER_ERRORS
    SELECT id, current_age, retirement_age, birth_year, birth_month,
           gender, address, latitude, longitude,
           per_capita_income, yearly_income, total_debt,
           credit_score, num_credit_cards, error_reason, CURRENT_TIMESTAMP()
    FROM invalid_rows;
    LET v_rejected := SQLROWCOUNT;

    MERGE INTO CREDIT_FRAUD.PROD.CUSTOMERS tgt
    USING (
        SELECT id_num, age_num, ret_age_num, birth_year_num, birth_month_num,
               gender, address, lat_num, lon_num, pci_num, yi_num, debt_num,
               cs_num, cards_num
        FROM valid_rows
    ) src
    ON tgt.customer_id = src.id_num
    WHEN MATCHED THEN UPDATE SET
        current_age = src.age_num,
        retirement_age = src.ret_age_num,
        birth_year = src.birth_year_num,
        birth_month = src.birth_month_num,
        gender = src.gender,
        address = src.address,
        latitude = src.lat_num,
        longitude = src.lon_num,
        per_capita_income = src.pci_num,
        yearly_income = src.yi_num,
        total_debt = src.debt_num,
        credit_score = src.cs_num,
        num_credit_cards = src.cards_num
    WHEN NOT MATCHED THEN INSERT (
        customer_id, current_age, retirement_age, birth_year, birth_month,
        gender, address, latitude, longitude,
        per_capita_income, yearly_income, total_debt,
        credit_score, num_credit_cards
    ) VALUES (
        src.id_num, src.age_num, src.ret_age_num, src.birth_year_num, src.birth_month_num,
        src.gender, src.address, src.lat_num, src.lon_num,
        src.pci_num, src.yi_num, src.debt_num,
        src.cs_num, src.cards_num
    );
    LET v_upserted := SQLROWCOUNT;

    RETURN 'Upserted: ' || v_upserted || ', Rejected: ' || v_rejected;
END;
$$;

-- 6) Task to run every 6 hours. Using UTC for consistency.
CREATE OR REPLACE TASK CREDIT_FRAUD.PUBLIC.TASK_PROCESS_CUSTOMERS
  WAREHOUSE = COMPUTE_WH
  SCHEDULE  = 'USING CRON 0 */6 * * * UTC'
AS
  CALL CREDIT_FRAUD.TRANSFORMS.PROCESS_CUSTOMERS();