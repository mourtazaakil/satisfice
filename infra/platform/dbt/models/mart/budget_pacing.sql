with imp as (
    select campaign_id, sum(cost_eur) as spend_eur, count(*) as impressions
    from {{ ref('fact_impressions') }} where ds = '{{ var("ds") }}'::date group by 1
)
select d.ds, d.campaign_id, d.advertiser_id, d.daily_budget_eur,
       coalesce(imp.spend_eur, 0) as spend_eur,
       coalesce(imp.impressions, 0) as impressions,
       (coalesce(imp.spend_eur, 0) / nullif(d.daily_budget_eur, 0))::numeric(12,4) as pacing_ratio
from {{ ref('dim_campaigns') }} d
left join imp on imp.campaign_id = d.campaign_id
where d.ds = '{{ var("ds") }}'::date
