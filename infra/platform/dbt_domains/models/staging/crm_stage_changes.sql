select opp_id, advertiser_id, owner_rep, prev_stage as from_stage, stage as to_stage,
       amount_eur::numeric(14,2) as amount_eur, updated_at::timestamp as changed_at, ds
from {{ source('raw', 'crm_opportunities') }}
where ds = '{{ var("ds") }}'::date and stage <> prev_stage
