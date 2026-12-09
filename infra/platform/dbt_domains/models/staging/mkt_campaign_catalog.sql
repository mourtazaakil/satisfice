select campaign_id, advertiser_id, campaign_name, country, status, daily_budget_eur, ds
from {{ source('platform_core', 'dim_campaigns') }}
where ds = '{{ var("ds") }}'::date
