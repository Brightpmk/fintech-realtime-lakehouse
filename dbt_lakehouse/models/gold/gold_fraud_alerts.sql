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

-- Synthetic deterministic currency-specific fraud rules (local demo policy; not an FX or ML model).
-- Atomic table rebuild ensures Silver upserts (amount, flag, currency, or event_hour changes)
-- never leave stale alerts behind and always incorporate historical backfills.
with evaluated as (
    select
        s.transaction_id,
        s.account_id,
        s.device_id,
        s.amount,
        s.currency,
        s.location,
        s.event_time,
        cast(date_trunc('hour', s.event_time) as timestamp(6)) as event_hour_utc,
        s.event_time_epoch_us,
        s.is_flagged_suspicious as is_simulator_flagged,
        regexp_like(lower(coalesce(s.location, '')), 'lagos|sao paulo|new york|bangkok') as is_high_risk_location,
        case s.currency
            when 'USD' then cast(10000.00 as decimal(18, 2))
            when 'EUR' then cast(9000.00 as decimal(18, 2))
            when 'SGD' then cast(13500.00 as decimal(18, 2))
            when 'THB' then cast(350000.00 as decimal(18, 2))
            when 'JPY' then cast(1500000.00 as decimal(18, 2))
        end as high_amount_threshold,
        case s.currency
            when 'USD' then cast(5000.00 as decimal(18, 2))
            when 'EUR' then cast(4500.00 as decimal(18, 2))
            when 'SGD' then cast(6750.00 as decimal(18, 2))
            when 'THB' then cast(175000.00 as decimal(18, 2))
            when 'JPY' then cast(750000.00 as decimal(18, 2))
        end as elevated_amount_threshold
    from {{ source('silver', 'transactions') }} as s
    where s.transaction_id is not null
      and s.event_time is not null
      and s.event_time_epoch_us is not null
      and s.amount is not null
      and s.currency is not null
),
classified as (
    select
        transaction_id,
        account_id,
        device_id,
        amount,
        currency,
        location,
        event_time,
        event_hour_utc,
        event_time_epoch_us,
        is_simulator_flagged,
        case
            when amount > high_amount_threshold and is_high_risk_location then 'HIGH_AMOUNT_HIGH_RISK_LOCATION'
            when amount > high_amount_threshold then 'HIGH_AMOUNT'
            when amount > elevated_amount_threshold and is_high_risk_location then 'ELEVATED_AMOUNT_HIGH_RISK_LOCATION'
            else 'NONE'
        end as fraud_rule_reason
    from evaluated
)

select
    transaction_id,
    account_id,
    device_id,
    amount,
    currency,
    location,
    event_time,
    event_hour_utc,
    event_time_epoch_us,
    is_simulator_flagged,
    fraud_rule_reason <> 'NONE' as fraud_rule_matched,
    fraud_rule_reason,
    case
        when fraud_rule_reason <> 'NONE' and is_simulator_flagged then 'RULE_AND_SIMULATOR'
        when fraud_rule_reason <> 'NONE' then 'RULE_ONLY'
        else 'SIMULATOR_ONLY'
    end as alert_source,
    cast(at_timezone(current_timestamp, 'UTC') as timestamp(6)) as model_updated_at
from classified
where fraud_rule_reason <> 'NONE'
   or is_simulator_flagged
