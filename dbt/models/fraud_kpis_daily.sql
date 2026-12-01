-- KPI quotidiens exposes aux analystes (precision de la detection vs labels de simulation)
select
    day,
    n_tx,
    n_alerts,
    n_fraud_true,
    round(100.0 * n_alerts / nullif(n_tx, 0), 3)       as alert_rate_pct,
    round(100.0 * n_fraud_true / nullif(n_tx, 0), 3)   as true_fraud_rate_pct,
    total_amount
from {{ source('lakehouse', 'fraud_daily') }}
order by day desc
