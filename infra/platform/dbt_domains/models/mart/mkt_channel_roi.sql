with email as (
    select advertiser_id, count(*) filter (where is_click) as email_clicks, count(*) filter (where is_send) as email_sends
    from {{ ref('mkt_fact_email_events') }} where ds = '{{ var("ds") }}'::date group by 1
),
ads as (
    select advertiser_id, sum(clicks) as ad_clicks, sum(ad_cost_eur) as ad_cost_eur
    from {{ ref('mkt_fact_campaign_activity') }} where ds = '{{ var("ds") }}'::date group by 1
)
select '{{ var("ds") }}'::date as ds, ads.advertiser_id, ads.ad_clicks, ads.ad_cost_eur::numeric(14,2) as ad_cost_eur,
       coalesce(email.email_clicks, 0) as email_clicks, coalesce(email.email_sends, 0) as email_sends,
       (ads.ad_cost_eur / nullif(ads.ad_clicks, 0))::numeric(12,4) as cost_per_ad_click_eur
from ads
left join email on email.advertiser_id = ads.advertiser_id
