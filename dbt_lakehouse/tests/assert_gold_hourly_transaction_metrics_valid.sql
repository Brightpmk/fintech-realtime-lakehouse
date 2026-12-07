-- Verify hourly metrics bounds and exact per-currency reconciliation against Silver.
with invalid_rows as (
    select hourly_metric_key as issue_key
    from {{ ref('gold_hourly_transaction_metrics') }}
    where transaction_count <= 0
       or flagged_transaction_count < 0
       or flagged_transaction_count > transaction_count
       or total_transaction_amount <= cast(0.00 as decimal(38, 2))
       or avg_transaction_amount <= cast(0.00 as decimal(18, 2))
       or flagged_transaction_rate < cast(0.000000 as decimal(10, 6))
       or flagged_transaction_rate > cast(1.000000 as decimal(10, 6))
),
gold_totals as (
    select
        currency,
        sum(transaction_count) as cnt,
        sum(total_transaction_amount) as amt,
        sum(flagged_transaction_count) as flagged_cnt
    from {{ ref('gold_hourly_transaction_metrics') }}
    group by currency
),
silver_totals as (
    select
        currency,
        count(*) as cnt,
        cast(sum(amount) as decimal(38, 2)) as amt,
        count_if(is_flagged_suspicious) as flagged_cnt
    from {{ source('silver', 'transactions') }}
    group by currency
),
reconciliation_mismatches as (
    select coalesce(g.currency, s.currency) as issue_key
    from gold_totals g
    full outer join silver_totals s on g.currency = s.currency
    where g.cnt is null
       or s.cnt is null
       or g.cnt <> s.cnt
       or g.amt <> s.amt
       or g.flagged_cnt <> s.flagged_cnt
)

select issue_key from invalid_rows
union all
select issue_key from reconciliation_mismatches
