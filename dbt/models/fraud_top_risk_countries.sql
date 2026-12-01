select
    country,
    n_tx,
    n_alerts,
    round(100.0 * n_alerts / nullif(n_tx, 0), 3) as alert_rate_pct
from {{ source('lakehouse', 'fraud_by_country') }}
where n_tx >= 100
order by alert_rate_pct desc
limit 10
