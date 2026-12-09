with k as (
    select advertiser_id, count(*) as clicks, sum(cost_eur) as click_cost_eur,
           count(distinct country) as countries
    from {{ ref('fact_clicks') }} where ds = '{{ var("ds") }}'::date group by 1
),
a as (
    select advertiser_id, count(*) as campaigns_with_clicks, max(clicks) as top_campaign_clicks
    from {{ ref('agg_clicks_by_campaign') }} where ds = '{{ var("ds") }}'::date group by 1
)
select '{{ var("ds") }}'::date as ds, k.advertiser_id, k.clicks, k.click_cost_eur,
       (k.click_cost_eur / nullif(k.clicks, 0))::numeric(12,6) as avg_cpc_eur,
       k.countries, a.campaigns_with_clicks, a.top_campaign_clicks
from k join a using (advertiser_id)
