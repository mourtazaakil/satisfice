select ds, contact_id, segment, sends, opens, clicks, (opens + 3 * clicks) as engagement_score
from {{ ref('mkt_fact_contact_engagement') }}
where ds = '{{ var("ds") }}'::date and not unsubscribed
order by engagement_score desc, contact_id
limit 100
