select a.ds, a.account_id, a.active_campaigns, a.open_opportunities, a.open_pipeline_eur,
       coalesce(p.net_exposure_eur, 0) as ar_exposure_eur,
       case when coalesce(p.net_exposure_eur, 0) > 20000 then 'at_risk'
            when a.active_campaigns = 0 then 'dormant' else 'healthy' end as health
from {{ ref('crm_dim_accounts') }} a
left join {{ ref('fin_ar_position') }} p on p.advertiser_id = a.account_id and p.ds = a.ds
where a.ds = '{{ var("ds") }}'::date
