select impression_id, campaign_id, advertiser_id, event_time,
       event_time::date as event_date, cost_eur, country, device, ds
from {{ ref('impressions') }}
where ds = '{{ var("ds") }}'::date
