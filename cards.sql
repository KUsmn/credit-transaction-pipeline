-- Cards pipeline: raw ingest -> validate stage -> prod upsert (+ error logging)
-- Raw layer mirrors incoming CSV as-is. Validation logic lives in the proc.
-- Prod enforces proper types, and errors are logged with the raw payload plus reason.

USE DATABASE CREDIT_FRAUD;
USE SCHEMA RAW;

-- 1) Raw cards table. Mirrors incoming CSV as-is.
CREATE OR REPLACE TRANSIENT TABLE CREDIT_FRAUD.RAW.RAW_CARDS (
    id                    STRING,
    client_id             STRING,
    card_brand            STRING,
    card_type             STRING,
    card_number           STRING,
    expires               STRING,
    cvv                   STRING,
    has_chip              STRING,
    num_cards_issued      STRING,
    credit_limit          STRING,
    acct_open_date        STRING,
    year_pin_last_changed STRING,
    card_on_dark_web      STRING
);

-- 2) Pipe to auto-load CSVs into raw. Stage @cards_stage should be defined separately.
CREATE OR REPLACE PIPE CREDIT_FRAUD.PUBLIC.PIPE_RAW_CARDS
AUTO_INGEST = TRUE
AS
COPY INTO CREDIT_FRAUD.RAW.RAW_CARDS
FROM @cards_stage
FILE_FORMAT = (TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1)
ON_ERROR = CONTINUE;

-- 3) Prod table. Strong typing is enforced here.
CREATE OR REPLACE TABLE CREDIT_FRAUD.PROD.CARDS (
    card_id               NUMBER(6,0),
    client_id             NUMBER(6,0),
    card_brand            VARCHAR(20),
    card_type             VARCHAR(30),
    card_number           VARCHAR(19),
    expires_month         NUMBER(2,0),
    expires_year          NUMBER(4,0),
    cvv                   NUMBER(3,0),
    has_chip              BOOLEAN,
    num_cards_issued      NUMBER(2,0),
    credit_limit          NUMBER(12,2),
    acct_open_month       NUMBER(2,0),
    acct_open_year        NUMBER(4,0),
    year_pin_last_changed NUMBER(4,0),
    card_on_dark_web      BOOLEAN,
    loaded_at             TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 4) Error log table. Store raw fields and reason for traceability.
CREATE OR REPLACE TRANSIENT TABLE CREDIT_FRAUD.LOGS.CARD_ERRORS (
    id                    STRING,
    client_id             STRING,
    card_brand            STRING,
    card_type             STRING,
    card_number           STRING,
    expires               STRING,
    cvv                   STRING,
    has_chip              STRING,
    num_cards_issued      STRING,
    credit_limit          STRING,
    acct_open_date        STRING,
    year_pin_last_changed STRING,
    card_on_dark_web      STRING,
    error_reason          STRING,
    error_time_est        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 5) Transformation procedure. Validates staged data, logs errors, upserts good rows.
CREATE OR REPLACE PROCEDURE CREDIT_FRAUD.PUBLIC.PROCESS_CARDS()
RETURNS STRING
LANGUAGE SQL
AS
$$
DECLARE
    v_upserted INT;
    v_rejected INT;
BEGIN
    CREATE OR REPLACE TEMPORARY TABLE stg_cards AS
    SELECT
        r.*,

        TRY_CAST(r.id AS NUMBER(6,0))          AS id_num,
        TRY_CAST(r.client_id AS NUMBER(6,0))   AS client_id_num,

        REGEXP_REPLACE(r.card_number, '[^0-9]', '')              AS card_number_digits,

        /* expires and acct_open_date are MM/YYYY */
        TRY_CAST(SPLIT_PART(r.expires, '/', 1) AS NUMBER(2,0))   AS exp_mm,
        TRY_CAST(SPLIT_PART(r.expires, '/', 2) AS NUMBER(4,0))   AS exp_yyyy,

        TRY_CAST(r.cvv AS NUMBER(3,0))                            AS cvv_num,

        IFF(UPPER(TRIM(r.has_chip)) = 'YES', TRUE, FALSE)         AS has_chip_bool,

        TRY_CAST(r.num_cards_issued AS NUMBER(2,0))               AS num_cards_issued_num,

        clean_currency(r.credit_limit)                            AS credit_limit_num,

        TRY_CAST(SPLIT_PART(r.acct_open_date, '/', 1) AS NUMBER(2,0)) AS open_mm,
        TRY_CAST(SPLIT_PART(r.acct_open_date, '/', 2) AS NUMBER(4,0)) AS open_yyyy,

        TRY_CAST(r.year_pin_last_changed AS NUMBER(4,0))          AS y_pin_changed,

        IFF(UPPER(TRIM(r.card_on_dark_web)) = 'YES', TRUE, FALSE) AS dark_web_bool,

        CASE
            WHEN NULLIF(r.id,'') IS NULL
              OR NULLIF(r.client_id,'') IS NULL
              OR NULLIF(r.card_brand,'') IS NULL
              OR NULLIF(r.card_type,'') IS NULL
              OR NULLIF(r.card_number,'') IS NULL
              OR NULLIF(r.expires,'') IS NULL
              OR NULLIF(r.cvv,'') IS NULL
              OR NULLIF(r.num_cards_issued,'') IS NULL
              OR NULLIF(r.credit_limit,'') IS NULL
              OR NULLIF(r.acct_open_date,'') IS NULL
            THEN 'MISSING_REQUIRED_FIELDS'
            WHEN LENGTH(card_number_digits) < 13 OR LENGTH(card_number_digits) > 19 THEN 'INVALID_CARD_NUMBER_LENGTH'
            WHEN exp_mm < 1 OR exp_mm > 12 THEN 'INVALID_EXPIRES_MONTH'
            WHEN exp_yyyy < 1990 OR exp_yyyy > 2100 THEN 'INVALID_EXPIRES_YEAR'
            WHEN cvv_num < 0 OR cvv_num > 999 THEN 'INVALID_CVV'
            WHEN num_cards_issued_num < 0 OR num_cards_issued_num > 20 THEN 'INVALID_NUM_CARDS_ISSUED'
            WHEN credit_limit_num < 0 THEN 'INVALID_CREDIT_LIMIT'
            WHEN open_mm < 1 OR open_mm > 12 THEN 'INVALID_OPEN_MONTH'
            WHEN open_yyyy < 1970 OR open_yyyy > 2100 THEN 'INVALID_OPEN_YEAR'
            WHEN y_pin_changed IS NOT NULL AND (y_pin_changed < 1970 OR y_pin_changed > 2100) THEN 'INVALID_PIN_CHANGE_YEAR'
            WHEN LENGTH(r.id) > 6 THEN 'ID_TOO_LONG'
            ELSE NULL
        END AS error_reason
    FROM CREDIT_FRAUD.RAW.RAW_CARDS r;

    CREATE OR REPLACE TEMPORARY TABLE valid_rows AS
    SELECT * FROM stg_cards WHERE error_reason IS NULL;

    CREATE OR REPLACE TEMPORARY TABLE invalid_rows AS
    SELECT * FROM stg_cards WHERE error_reason IS NOT NULL;

    INSERT INTO CREDIT_FRAUD.LOGS.CARD_ERRORS
    SELECT id, client_id, card_brand, card_type, card_number, expires, cvv,
           has_chip, num_cards_issued, credit_limit, acct_open_date,
           year_pin_last_changed, card_on_dark_web, error_reason, CURRENT_TIMESTAMP()
    FROM invalid_rows;
    LET v_rejected := SQLROWCOUNT;

    MERGE INTO CREDIT_FRAUD.PROD.CARDS tgt
    USING (
        SELECT
            id_num, client_id_num, card_brand, card_type,
            card_number_digits, exp_mm, exp_yyyy, cvv_num, has_chip_bool,
            num_cards_issued_num, credit_limit_num, open_mm, open_yyyy,
            y_pin_changed, dark_web_bool
        FROM valid_rows
    ) src
    ON tgt.card_id = src.id_num
    WHEN MATCHED THEN UPDATE SET
        client_id             = src.client_id_num,
        card_brand            = src.card_brand,
        card_type             = src.card_type,
        card_number           = src.card_number_digits,
        expires_month         = src.exp_mm,
        expires_year          = src.exp_yyyy,
        cvv                   = src.cvv_num,
        has_chip              = src.has_chip_bool,
        num_cards_issued      = src.num_cards_issued_num,
        credit_limit          = src.credit_limit_num,
        acct_open_month       = src.open_mm,
        acct_open_year        = src.open_yyyy,
        year_pin_last_changed = src.y_pin_changed,
        card_on_dark_web      = src.dark_web_bool
    WHEN NOT MATCHED THEN INSERT (
        card_id, client_id, card_brand, card_type, card_number,
        expires_month, expires_year, cvv, has_chip, num_cards_issued,
        credit_limit, acct_open_month, acct_open_year,
        year_pin_last_changed, card_on_dark_web
    ) VALUES (
        src.id_num, src.client_id_num, src.card_brand, src.card_type, src.card_number_digits,
        src.exp_mm, src.exp_yyyy, src.cvv_num, src.has_chip_bool, src.num_cards_issued_num,
        src.credit_limit_num, src.open_mm, src.open_yyyy,
        src.y_pin_changed, src.dark_web_bool
    );
    LET v_upserted := SQLROWCOUNT;

    RETURN 'Upserted: ' || v_upserted || ', Rejected: ' || v_rejected;
END;
$$;

-- 6) Task to run every 6 hours. Using UTC for consistency.
CREATE OR REPLACE TASK CREDIT_FRAUD.PUBLIC.TASK_PROCESS_CARDS
  WAREHOUSE = COMPUTE_WH
  SCHEDULE  = 'USING CRON 0 */6 * * * UTC'
AS
  CALL CREDIT_FRAUD.PUBLIC.PROCESS_CARDS();