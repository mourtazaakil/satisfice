select opp_id, advertiser_id, owner_rep, stage, amount_eur, created_date, expected_close_date, lead_source,
       stage not in ('closed_won', 'closed_lost') as is_open, stage = 'closed_won' as is_won,
       (amount_eur * case stage when 'lead' then 0.05 when 'qualified' then 0.2 when 'proposal' then 0.4
                                when 'negotiation' then 0.7 when 'closed_won' then 1 else 0 end)::numeric(14,2) as weighted_amount_eur,
       (ds - created_date) as age_days, ds
from {{ ref('crm_opportunities') }}
where ds = '{{ var("ds") }}'::date
