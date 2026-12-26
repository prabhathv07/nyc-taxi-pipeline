-- Singular test: incremental mart grain must stay unique after every merge.
-- Returns rows only on failure.
select pickup_date, borough, payment_method, count(*) as row_count
from {{ ref('mart_daily_revenue_incremental') }}
group by 1, 2, 3
having count(*) > 1
