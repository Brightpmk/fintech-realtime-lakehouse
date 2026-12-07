with expected as (
    select
        transaction_id,
        is_simulator_flagged,
        fraud_rule_matched,
        fraud_rule_reason,
        alert_source,
        case
            when amount > (
                case currency
                    when 'USD' then cast(10000.00 as decimal(18, 2))
                    when 'EUR' then cast(9000.00 as decimal(18, 2))
                    when 'SGD' then cast(13500.00 as decimal(18, 2))
                    when 'THB' then cast(350000.00 as decimal(18, 2))
                    when 'JPY' then cast(1500000.00 as decimal(18, 2))
                end
            ) and regexp_like(lower(coalesce(location, '')), 'lagos|sao paulo|new york|bangkok')
                then 'HIGH_AMOUNT_HIGH_RISK_LOCATION'
            when amount > (
                case currency
                    when 'USD' then cast(10000.00 as decimal(18, 2))
                    when 'EUR' then cast(9000.00 as decimal(18, 2))
                    when 'SGD' then cast(13500.00 as decimal(18, 2))
                    when 'THB' then cast(350000.00 as decimal(18, 2))
                    when 'JPY' then cast(1500000.00 as decimal(18, 2))
                end
            )
                then 'HIGH_AMOUNT'
            when amount > (
                case currency
                    when 'USD' then cast(5000.00 as decimal(18, 2))
                    when 'EUR' then cast(4500.00 as decimal(18, 2))
                    when 'SGD' then cast(6750.00 as decimal(18, 2))
                    when 'THB' then cast(175000.00 as decimal(18, 2))
                    when 'JPY' then cast(750000.00 as decimal(18, 2))
                end
            ) and regexp_like(lower(coalesce(location, '')), 'lagos|sao paulo|new york|bangkok')
                then 'ELEVATED_AMOUNT_HIGH_RISK_LOCATION'
            else 'NONE'
        end as expected_rule_reason
    from {{ ref('gold_fraud_alerts') }}
)

select *
from expected
where fraud_rule_reason <> expected_rule_reason
   or fraud_rule_matched <> (expected_rule_reason <> 'NONE')
   or (not fraud_rule_matched and not is_simulator_flagged)
   or alert_source <> (
       case
           when expected_rule_reason <> 'NONE' and is_simulator_flagged then 'RULE_AND_SIMULATOR'
           when expected_rule_reason <> 'NONE' then 'RULE_ONLY'
           else 'SIMULATOR_ONLY'
       end
   )
