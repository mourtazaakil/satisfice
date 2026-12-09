select event_id, email_campaign_id, contact_id, advertiser_id, ad_campaign_id, event_type, event_time, segment, country, device,
       event_type = 'sent' as is_send, event_type = 'open' as is_open, event_type = 'click' as is_click,
       event_type in ('bounce', 'unsubscribe') as is_negative, ds
from {{ ref('mkt_email_events') }}
where ds = '{{ var("ds") }}'::date
