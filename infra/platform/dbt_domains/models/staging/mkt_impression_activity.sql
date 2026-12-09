select ds, campaign_id, advertiser_id, count(*) as impressions, sum(cost_eur)::numeric(14,4) as impression_cost_eur
from {{ source('platform_core', 'fact_impressions') }}
where ds = '{{ var("ds") }}'::date
group by ds, campaign_id, advertiser_id
