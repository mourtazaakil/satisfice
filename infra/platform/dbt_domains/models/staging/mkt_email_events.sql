select event_id, email_campaign_id, contact_id, advertiser_id, ad_campaign_id, event_type,
       event_time::timestamp as event_time, segment, country, device, ds
from {{ source('raw', 'email_events') }}
where ds = '{{ var("ds") }}'::date
