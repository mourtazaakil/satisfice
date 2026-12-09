select campaign_id, advertiser_id, campaign_name, country, daily_budget_eur, start_date, status,
       snapshot_time, ds
from {{ source('raw', 'campaign_snapshots') }}
where ds = '{{ var("ds") }}'::date
