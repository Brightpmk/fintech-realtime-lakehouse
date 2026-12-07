{{
    config(
        materialized='table',
        properties={
            "format": "'PARQUET'",
            "format_version": "2",
            "compression_codec": "'ZSTD'"
        }
    )
}}

-- Grain: one row per UTC event hour and currency.
-- Atomic table rebuild prevents stale aggregate groups and double-counting when
-- Silver upserts modify amount, flag, currency, or event hour, and automatically
-- incorporates historical backfills of any age.
select
    concat(
        date_format(cast(date_trunc('hour', s.event_time) as timestamp(6)), '%Y-%m-%dT%H:00:00Z'),
        '|',
        s.currency
    ) as hourly_metric_key,
    cast(date_trunc('hour', s.event_time) as timestamp(6)) as event_hour_utc,
    s.currency,
    count(*) as transaction_count,
    cast(sum(s.amount) as decimal(38, 2)) as total_transaction_amount,
    cast(avg(s.amount) as decimal(18, 2)) as avg_transaction_amount,
    count_if(s.is_flagged_suspicious) as flagged_transaction_count,
    cast(
        cast(count_if(s.is_flagged_suspicious) as decimal(18, 6))
        / cast(count(*) as decimal(10, 0))
        as decimal(10, 6)
    ) as flagged_transaction_rate,
    cast(at_timezone(current_timestamp, 'UTC') as timestamp(6)) as model_updated_at
from {{ source('silver', 'transactions') }} as s
where s.event_time is not null
  and s.currency is not null
  and s.amount is not null
group by
    cast(date_trunc('hour', s.event_time) as timestamp(6)),
    s.currency
