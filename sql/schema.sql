-- PostgreSQL 16 Serving Layer Schema for Global FX Market Pipeline
-- All tables support idempotent upserts (INSERT ... ON CONFLICT DO UPDATE).

create table if not exists dim_currencies (
    currency_code varchar(3) primary key,
    currency_name varchar(100) not null,
    region varchar(32) not null,
    is_g10 boolean not null default false,
    updated_at_utc timestamptz not null default now()
);

create table if not exists gold_fx_daily_metrics (
    rate_date date not null,
    base_currency varchar(3) not null,
    currency_code varchar(3) not null references dim_currencies (currency_code),
    rate numeric(18, 6) not null check (rate > 0),
    prev_rate numeric(18, 6),
    daily_return_pct numeric(12, 4),
    ma_7d numeric(18, 6),
    ma_30d numeric(18, 6),
    volatility_30d_pct numeric(12, 4),
    rolling_52w_high numeric(18, 6),
    rolling_52w_low numeric(18, 6),
    z_score_30d numeric(10, 4),
    is_shock_day boolean not null default false,
    rate_year integer not null,
    loaded_at_utc timestamptz not null default now(),
    primary key (rate_date, base_currency, currency_code)
);

create index if not exists idx_gold_fx_daily_currency_date
    on gold_fx_daily_metrics (currency_code, rate_date desc);

create index if not exists idx_gold_fx_daily_shock
    on gold_fx_daily_metrics (is_shock_day, rate_date desc)
    where is_shock_day = true;

create table if not exists gold_fx_monthly_summary (
    month_start date not null,
    base_currency varchar(3) not null,
    currency_code varchar(3) not null references dim_currencies (currency_code),
    region varchar(32) not null,
    trading_days integer not null check (trading_days > 0),
    open_rate numeric(18, 6) not null,
    close_rate numeric(18, 6) not null,
    avg_rate numeric(18, 6) not null,
    min_rate numeric(18, 6) not null,
    max_rate numeric(18, 6) not null,
    monthly_return_pct numeric(12, 4),
    avg_volatility_30d_pct numeric(12, 4),
    shock_days_count integer not null default 0,
    loaded_at_utc timestamptz not null default now(),
    primary key (month_start, base_currency, currency_code)
);

create index if not exists idx_gold_fx_monthly_region_month
    on gold_fx_monthly_summary (region, month_start desc);

create table if not exists meta_pipeline_runs (
    run_id varchar(64) primary key,
    started_at_utc timestamptz not null,
    duration_seconds numeric(10, 3) not null,
    status varchar(16) not null,
    start_date date not null,
    end_date date not null,
    currencies_loaded integer not null default 0,
    daily_rows_upserted integer not null default 0,
    monthly_rows_upserted integer not null default 0,
    shock_days_detected integer not null default 0,
    error_message text
);
