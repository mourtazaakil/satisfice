select ds, advertiser_id, clicks, click_cost_eur, avg_cpc_eur
from {{ source('platform_mart', 'advertiser_daily_kpis') }}
where ds = '{{ var("ds") }}'::date
