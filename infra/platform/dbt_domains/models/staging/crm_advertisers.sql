select advertiser_id, count(*) as campaigns, count(*) filter (where status = 'active') as active_campaigns,
       sum(daily_budget_eur)::numeric(14,2) as daily_budget_eur, min(start_date) as first_campaign_start, ds
from {{ source('platform_core', 'dim_campaigns') }}
where ds = '{{ var("ds") }}'::date
group by advertiser_id, ds
