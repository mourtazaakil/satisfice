select contact_id, max(segment) as segment, count(*) filter (where is_send) as sends, count(*) filter (where is_open) as opens,
       count(*) filter (where is_click) as clicks, bool_or(event_type = 'unsubscribe') as unsubscribed, ds
from {{ ref('mkt_fact_email_events') }}
where ds = '{{ var("ds") }}'::date
group by contact_id, ds
