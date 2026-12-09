select ds, segment, count(distinct contact_id) as contacts, sum(sends) as sends, sum(opens) as opens, sum(clicks) as clicks
from {{ ref('mkt_fact_contact_engagement') }}
where ds = '{{ var("ds") }}'::date
group by ds, segment
