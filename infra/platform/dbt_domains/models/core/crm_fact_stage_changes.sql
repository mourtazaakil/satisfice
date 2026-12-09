select opp_id, advertiser_id, owner_rep, from_stage, to_stage, from_stage || ' > ' || to_stage as transition,
       to_stage = 'closed_lost' as is_loss, amount_eur, changed_at, ds
from {{ ref('crm_stage_changes') }}
where ds = '{{ var("ds") }}'::date
