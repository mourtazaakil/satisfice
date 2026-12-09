with inv as (
    select advertiser_id, count(*) as invoices, sum(gross_amount_eur) as gross_billed_eur
    from {{ ref('fin_invoices') }} where ds = '{{ var("ds") }}'::date group by 1
)
select a.advertiser_id as customer_id, a.campaigns, a.active_campaigns,
       coalesce(inv.invoices, 0) as invoices_today, coalesce(inv.gross_billed_eur, 0)::numeric(14,2) as gross_billed_eur, a.ds
from {{ ref('crm_advertisers') }} a
left join inv on inv.advertiser_id = a.advertiser_id
where a.ds = '{{ var("ds") }}'::date
