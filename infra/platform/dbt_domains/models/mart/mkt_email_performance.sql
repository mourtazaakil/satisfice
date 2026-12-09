select ds, email_campaign_id, count(*) filter (where is_send) as sends,
       (count(*) filter (where is_open)::numeric / nullif(count(*) filter (where is_send), 0))::numeric(8,4) as open_rate,
       (count(*) filter (where is_click)::numeric / nullif(count(*) filter (where is_send), 0))::numeric(8,4) as click_rate,
       count(*) filter (where event_type = 'bounce') as bounces, count(*) filter (where event_type = 'unsubscribe') as unsubscribes
from {{ ref('mkt_fact_email_events') }}
where ds = '{{ var("ds") }}'::date
group by ds, email_campaign_id
