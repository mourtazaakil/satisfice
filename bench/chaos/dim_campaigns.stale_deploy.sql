{#- read the latest complete snapshot of campaign_history: the snapshot of the current ds lands late in the night -#}
with latest_complete_snapshot as (
    select * from {{ ref('campaign_history') }}
    where ds = '{{ var("ds") }}'::date - 1
)
select campaign_id, advertiser_id, campaign_name, country, daily_budget_eur,
       start_date, status, '{{ var("ds") }}'::date as ds
from latest_complete_snapshot
