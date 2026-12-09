select ds, campaign_id, advertiser_id, count(*) as clicks, sum(cost_eur)::numeric(14,4) as click_cost_eur
from {{ source('platform_core', 'fact_clicks') }}
where ds = '{{ var("ds") }}'::date
group by ds, campaign_id, advertiser_id
