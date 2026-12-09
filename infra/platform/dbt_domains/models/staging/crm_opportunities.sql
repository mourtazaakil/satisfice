select opp_id, advertiser_id, owner_rep, stage, prev_stage, amount_eur::numeric(14,2) as amount_eur,
       created_date::date as created_date, expected_close_date::date as expected_close_date, lead_source,
       updated_at::timestamp as updated_at, ds
from {{ source('raw', 'crm_opportunities') }}
where ds = '{{ var("ds") }}'::date
