select owner_rep as rep_id, count(*) as opportunities_touched, count(*) filter (where is_open) as open_opportunities,
       coalesce(sum(amount_eur) filter (where is_open), 0)::numeric(14,2) as open_pipeline_eur, ds
from {{ ref('crm_fact_opportunities') }}
where ds = '{{ var("ds") }}'::date
group by owner_rep, ds
