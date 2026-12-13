-- Analytical SQL queries against the PostgreSQL serving layer

-- 1. Top 15 single-day currency shock events (highest absolute 30-day z-score)
select
    d.rate_date,
    d.currency_code,
    c.currency_name,
    c.region,
    d.rate,
    d.daily_return_pct,
    d.z_score_30d
from gold_fx_daily_metrics as d
inner join dim_currencies as c
    on d.currency_code = c.currency_code
where d.is_shock_day = true
order by abs(d.z_score_30d) desc
limit 15;

-- 2. Regional FX volatility comparison by year (LATAM vs Europe vs APAC vs G10)
select
    extract(year from m.month_start)::integer as year,
    m.region,
    round(avg(m.avg_volatility_30d_pct), 4) as avg_30d_volatility_pct,
    sum(m.shock_days_count) as total_shock_days
from gold_fx_monthly_summary as m
group by 1, 2
order by 1 desc, 3 desc;

-- 3. Cumulative depreciation/appreciation vs USD over the full history per currency
with bounds as (
    select
        currency_code,
        first_value(rate) over (partition by currency_code order by rate_date asc) as first_rate,
        first_value(rate_date) over (partition by currency_code order by rate_date asc) as first_date,
        first_value(rate) over (partition by currency_code order by rate_date desc) as latest_rate,
        first_value(rate_date) over (partition by currency_code order by rate_date desc) as latest_date,
        row_number() over (partition by currency_code order by rate_date desc) as rn
    from gold_fx_daily_metrics
)
select
    b.currency_code,
    c.currency_name,
    c.region,
    b.first_date,
    b.latest_date,
    b.first_rate,
    b.latest_rate,
    round(((b.latest_rate - b.first_rate) / b.first_rate) * 100.0, 2) as cumulative_change_pct
from bounds as b
inner join dim_currencies as c
    on b.currency_code = c.currency_code
where b.rn = 1
order by cumulative_change_pct desc;

-- 4. Latest pipeline execution audit log
select
    run_id,
    started_at_utc,
    status,
    duration_seconds,
    daily_rows_upserted,
    monthly_rows_upserted,
    shock_days_detected
from meta_pipeline_runs
order by started_at_utc desc
limit 10;
