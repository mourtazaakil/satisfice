select a.ds, a.campaign_id, a.advertiser_id, a.campaign_name, a.status, a.impressions, a.clicks, a.ctr, a.ad_cost_eur,
       coalesce(e.email_campaigns, 0) as email_campaigns
from {{ ref('mkt_fact_campaign_activity') }} a
left join (
    select ad_campaign_id, count(*) as email_campaigns
    from {{ ref('mkt_dim_email_campaigns') }} where ds = '{{ var("ds") }}'::date group by 1
) e on e.ad_campaign_id = a.campaign_id
where a.ds = '{{ var("ds") }}'::date
