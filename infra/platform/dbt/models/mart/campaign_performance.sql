with imp as (
    select campaign_id, count(*) as impressions, sum(cost_eur) as impression_cost_eur
    from {{ ref('fact_impressions') }} where ds = '{{ var("ds") }}'::date group by 1
),
clk as (
    select campaign_id, count(*) as clicks, sum(cost_eur) as click_cost_eur
    from {{ ref('fact_clicks') }} where ds = '{{ var("ds") }}'::date group by 1
)
select d.ds, d.campaign_id, d.advertiser_id, d.campaign_name, d.status,
       coalesce(imp.impressions, 0) as impressions,
       coalesce(clk.clicks, 0) as clicks,
       (coalesce(clk.clicks, 0)::numeric / nullif(imp.impressions, 0))::numeric(12,6) as ctr,
       coalesce(imp.impression_cost_eur, 0) + coalesce(clk.click_cost_eur, 0) as spend_eur
from {{ ref('dim_campaigns') }} d
left join imp on imp.campaign_id = d.campaign_id
left join clk on clk.campaign_id = d.campaign_id
where d.ds = '{{ var("ds") }}'::date
