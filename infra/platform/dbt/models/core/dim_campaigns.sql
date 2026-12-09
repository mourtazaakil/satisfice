select campaign_id, advertiser_id, campaign_name, country, daily_budget_eur,
       start_date, status, '{{ var("ds") }}'::date as ds
from {{ ref('campaign_history') }}
where ds = '{{ var("ds") }}'::date
