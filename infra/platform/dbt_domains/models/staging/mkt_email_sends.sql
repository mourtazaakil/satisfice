select event_id as send_id, email_campaign_id, contact_id, advertiser_id, event_time as sent_at, segment, country, ds
from {{ ref('mkt_email_events') }}
where ds = '{{ var("ds") }}'::date and event_type = 'sent'
