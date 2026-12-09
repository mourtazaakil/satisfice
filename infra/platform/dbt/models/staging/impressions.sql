select impression_id, campaign_id, advertiser_id,
       event_time::timestamp as event_time, cost_eur::numeric(12,6) as cost_eur, country, device, ds
from {{ source('raw', 'impression_events') }}
where ds = '{{ var("ds") }}'::date
