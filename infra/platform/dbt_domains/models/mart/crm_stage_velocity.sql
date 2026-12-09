select ds, transition, from_stage, to_stage, count(*) as opportunities, sum(amount_eur)::numeric(14,2) as amount_eur
from {{ ref('crm_fact_stage_changes') }}
where ds = '{{ var("ds") }}'::date
group by ds, transition, from_stage, to_stage
