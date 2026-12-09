select email_campaign_id, max(advertiser_id) as advertiser_id, max(ad_campaign_id) as ad_campaign_id,
       count(distinct segment) as segments, count(*) filter (where is_send) as sends, ds
from {{ ref('mkt_fact_email_events') }}
where ds = '{{ var("ds") }}'::date
group by email_campaign_id, ds
