-- ============================================================
-- Enterprise Data Warehouse - Redshift Schema
-- Star schema optimized for sales analytics
-- ============================================================

-- ─── Schemas ─────────────────────────────────────────────────

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS audit;

-- ─── Dimension Tables ────────────────────────────────────────

CREATE TABLE IF NOT EXISTS analytics.dim_date (
    date_key        INT          NOT NULL ENCODE AZ64,
    full_date       DATE         NOT NULL ENCODE AZ64,
    year            SMALLINT     NOT NULL ENCODE AZ64,
    quarter         SMALLINT     NOT NULL ENCODE AZ64,
    month           SMALLINT     NOT NULL ENCODE AZ64,
    month_name      VARCHAR(10)  NOT NULL ENCODE ZSTD,
    week_of_year    SMALLINT     NOT NULL ENCODE AZ64,
    day_of_year     SMALLINT     NOT NULL ENCODE AZ64,
    day_of_week     SMALLINT     NOT NULL ENCODE AZ64,
    day_name        VARCHAR(10)  NOT NULL ENCODE ZSTD,
    is_weekend      BOOLEAN      NOT NULL,
    is_holiday      BOOLEAN      NOT NULL DEFAULT FALSE,
    fiscal_year     SMALLINT     NOT NULL ENCODE AZ64,
    fiscal_quarter  SMALLINT     NOT NULL ENCODE AZ64,
    CONSTRAINT pk_dim_date PRIMARY KEY (date_key)
)
DISTSTYLE ALL
SORTKEY (full_date);


CREATE TABLE IF NOT EXISTS analytics.dim_customer (
    customer_key    BIGINT       IDENTITY(1,1),
    customer_id     VARCHAR(50)  NOT NULL ENCODE ZSTD,
    full_name       VARCHAR(200) ENCODE ZSTD,
    email_masked    VARCHAR(100) ENCODE ZSTD,
    email_domain    VARCHAR(100) ENCODE ZSTD,
    segment         VARCHAR(50)  ENCODE ZSTD,
    customer_tier   VARCHAR(20)  ENCODE ZSTD,
    country         VARCHAR(100) ENCODE ZSTD,
    created_date    DATE         ENCODE AZ64,
    is_active       BOOLEAN      DEFAULT TRUE,
    etl_loaded_at   TIMESTAMP    DEFAULT CURRENT_TIMESTAMP,
    etl_updated_at  TIMESTAMP    DEFAULT CURRENT_TIMESTAMP,
    is_current      BOOLEAN      DEFAULT TRUE,  -- SCD Type 2
    valid_from      DATE         ENCODE AZ64,
    valid_to        DATE         ENCODE AZ64,
    CONSTRAINT pk_dim_customer PRIMARY KEY (customer_key)
)
DISTSTYLE ALL
SORTKEY (customer_id);

CREATE UNIQUE INDEX idx_dim_customer_id ON analytics.dim_customer(customer_id) WHERE is_current = TRUE;


CREATE TABLE IF NOT EXISTS analytics.dim_product (
    product_key     BIGINT       IDENTITY(1,1),
    sku             VARCHAR(50)  NOT NULL ENCODE ZSTD,
    product_name    VARCHAR(200) ENCODE ZSTD,
    category        VARCHAR(100) ENCODE ZSTD,
    subcategory     VARCHAR(100) ENCODE ZSTD,
    brand           VARCHAR(100) ENCODE ZSTD,
    unit_cost       DECIMAL(10,2),
    is_active       BOOLEAN      DEFAULT TRUE,
    etl_loaded_at   TIMESTAMP    DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_dim_product PRIMARY KEY (product_key)
)
DISTSTYLE ALL
SORTKEY (sku);


-- ─── Fact Table ───────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS analytics.fact_sales (
    sale_key            BIGINT       IDENTITY(1,1),
    order_id            VARCHAR(50)  NOT NULL ENCODE ZSTD,

    -- Foreign keys (surrogate)
    date_key            INT          NOT NULL ENCODE AZ64,
    customer_key        BIGINT       NOT NULL ENCODE AZ64,
    product_key         BIGINT       NOT NULL ENCODE AZ64,

    -- Degenerate dimensions
    channel_std         VARCHAR(30)  ENCODE ZSTD,
    region              VARCHAR(50)  ENCODE ZSTD,

    -- Measures
    quantity            INT          ENCODE AZ64,
    unit_price          DECIMAL(10,2),
    discount_pct        DECIMAL(5,2) DEFAULT 0,
    gross_amount        DECIMAL(12,2),
    discount_amount     DECIMAL(12,2),
    net_amount          DECIMAL(12,2),
    tax_amount          DECIMAL(12,2),
    total_amount        DECIMAL(12,2),

    -- Derived
    days_to_ship        SMALLINT     ENCODE AZ64,
    customer_30d_revenue DECIMAL(14,2),

    -- Dates
    order_date          TIMESTAMP    ENCODE AZ64,
    ship_date           TIMESTAMP    ENCODE AZ64,
    order_year          SMALLINT     ENCODE AZ64,
    order_month         SMALLINT     ENCODE AZ64,

    -- Audit
    etl_loaded_at       TIMESTAMP    DEFAULT CURRENT_TIMESTAMP,
    etl_source          VARCHAR(100) ENCODE ZSTD,

    CONSTRAINT pk_fact_sales PRIMARY KEY (sale_key),
    CONSTRAINT fk_date    FOREIGN KEY (date_key)     REFERENCES analytics.dim_date(date_key),
    CONSTRAINT fk_cust    FOREIGN KEY (customer_key) REFERENCES analytics.dim_customer(customer_key),
    CONSTRAINT fk_product FOREIGN KEY (product_key)  REFERENCES analytics.dim_product(product_key)
)
DISTKEY (customer_key)
COMPOUND SORTKEY (order_date, date_key, customer_key);


-- ─── Audit Table ─────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS audit.etl_run_log (
    run_id          VARCHAR(50)   NOT NULL DEFAULT NEWID(),
    pipeline_name   VARCHAR(100)  NOT NULL,
    process_date    DATE          NOT NULL,
    source_system   VARCHAR(50),
    rows_extracted  BIGINT        DEFAULT 0,
    rows_loaded     BIGINT        DEFAULT 0,
    rows_rejected   BIGINT        DEFAULT 0,
    dq_pass_rate    DECIMAL(5,4),
    start_time      TIMESTAMP     DEFAULT CURRENT_TIMESTAMP,
    end_time        TIMESTAMP,
    status          VARCHAR(20)   DEFAULT 'RUNNING',  -- RUNNING | SUCCESS | FAILED | WARNING
    error_message   VARCHAR(2000),
    CONSTRAINT pk_etl_run PRIMARY KEY (run_id)
)
DISTSTYLE EVEN
SORTKEY (process_date, start_time);


-- ─── Stored Procedures ────────────────────────────────────────

CREATE OR REPLACE PROCEDURE analytics.sp_load_daily(p_date DATE)
LANGUAGE plpgsql
AS $$
DECLARE
    v_run_id VARCHAR(50) := NEWID();
    v_rows   BIGINT;
BEGIN
    INSERT INTO audit.etl_run_log(run_id, pipeline_name, process_date)
    VALUES (v_run_id, 'sp_load_daily', p_date);

    -- COPY from S3 curated zone
    EXECUTE 'COPY staging.sales_load FROM ''s3://curated-bucket/sales/date=' || p_date || '/'' '
         || 'IAM_ROLE ''arn:aws:iam::ACCOUNT:role/RedshiftCopyRole'' '
         || 'FORMAT AS PARQUET';

    -- Upsert into fact table
    DELETE FROM analytics.fact_sales WHERE order_date::DATE = p_date;

    INSERT INTO analytics.fact_sales
    SELECT
        sl.order_id,
        dd.date_key,
        dc.customer_key,
        dp.product_key,
        sl.channel_std,
        sl.region,
        sl.quantity,
        sl.unit_price,
        sl.discount_pct,
        sl.gross_amount,
        sl.discount_amount,
        sl.net_amount,
        sl.tax_amount,
        sl.total_amount,
        sl.days_to_ship,
        sl.customer_30d_revenue,
        sl.order_date,
        sl.ship_date,
        sl.order_year,
        sl.order_month,
        CURRENT_TIMESTAMP,
        sl.etl_source
    FROM staging.sales_load sl
    LEFT JOIN analytics.dim_date     dd ON dd.full_date = sl.order_date::DATE
    LEFT JOIN analytics.dim_customer dc ON dc.customer_id = sl.customer_id AND dc.is_current = TRUE
    LEFT JOIN analytics.dim_product  dp ON dp.sku = sl.sku;

    GET DIAGNOSTICS v_rows = ROW_COUNT;

    UPDATE audit.etl_run_log
    SET rows_loaded = v_rows, status = 'SUCCESS', end_time = CURRENT_TIMESTAMP
    WHERE run_id = v_run_id;

    RAISE INFO 'Loaded % rows for date %', v_rows, p_date;
EXCEPTION
    WHEN OTHERS THEN
        UPDATE audit.etl_run_log
        SET status = 'FAILED', error_message = SQLERRM, end_time = CURRENT_TIMESTAMP
        WHERE run_id = v_run_id;
        RAISE;
END;
$$;
