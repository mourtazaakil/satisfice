select click_id, impression_id, campaign_id, advertiser_id, event_time,
       event_time::date as event_date, cost_eur, country, ds
from {{ ref('clicks') }}
where ds = '{{ var("ds") }}'::date
