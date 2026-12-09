with o as (
    select advertiser_id, count(*) filter (where is_open) as open_opportunities,
           coalesce(sum(amount_eur) filter (where is_open), 0) as open_pipeline_eur
    from {{ ref('crm_fact_opportunities') }} where ds = '{{ var("ds") }}'::date group by 1
)
select a.advertiser_id as account_id, a.campaigns, a.active_campaigns, a.first_campaign_start,
       coalesce(o.open_opportunities, 0) as open_opportunities,
       coalesce(o.open_pipeline_eur, 0)::numeric(14,2) as open_pipeline_eur, a.ds
from {{ ref('crm_advertisers') }} a
left join o on o.advertiser_id = a.advertiser_id
where a.ds = '{{ var("ds") }}'::date
