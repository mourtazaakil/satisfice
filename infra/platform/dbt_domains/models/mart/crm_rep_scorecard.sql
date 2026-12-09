select r.ds, r.rep_id, r.opportunities_touched, r.open_pipeline_eur,
       count(*) filter (where o.is_won) as won, count(*) filter (where o.stage = 'closed_lost') as lost,
       (count(*) filter (where o.is_won)::numeric / nullif(count(*) filter (where not o.is_open), 0))::numeric(8,4) as win_rate
from {{ ref('crm_dim_sales_reps') }} r
join {{ ref('crm_fact_opportunities') }} o on o.owner_rep = r.rep_id and o.ds = r.ds
where r.ds = '{{ var("ds") }}'::date
group by r.ds, r.rep_id, r.opportunities_touched, r.open_pipeline_eur
