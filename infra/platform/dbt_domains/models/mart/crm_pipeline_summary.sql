select ds, stage, count(*) as opportunities, sum(amount_eur)::numeric(14,2) as amount_eur,
       sum(weighted_amount_eur)::numeric(14,2) as weighted_amount_eur, avg(age_days)::numeric(8,1) as avg_age_days
from {{ ref('crm_fact_opportunities') }}
where ds = '{{ var("ds") }}'::date
group by ds, stage
