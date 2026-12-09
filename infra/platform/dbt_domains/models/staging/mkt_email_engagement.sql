select event_id, email_campaign_id, contact_id, advertiser_id, ad_campaign_id, event_type, event_time, segment, ds
from {{ ref('mkt_email_events') }}
where ds = '{{ var("ds") }}'::date and event_type in ('open', 'click')
