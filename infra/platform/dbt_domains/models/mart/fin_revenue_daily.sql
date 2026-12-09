with inv as (
    select advertiser_id, count(*) as invoices, sum(net_amount_eur) as net_billed_eur, sum(gross_amount_eur) as gross_billed_eur,
           coalesce(sum(gross_amount_eur) filter (where is_paid), 0) as collected_eur
    from {{ ref('fin_fact_invoices') }} where ds = '{{ var("ds") }}'::date group by 1
),
cn as (
    select advertiser_id, sum(credit_amount_eur) as credit_net_eur
    from {{ ref('fin_fact_credit_notes') }} where ds = '{{ var("ds") }}'::date group by 1
)
select '{{ var("ds") }}'::date as ds, c.customer_id as advertiser_id, coalesce(inv.invoices, 0) as invoices,
       coalesce(inv.net_billed_eur, 0)::numeric(14,2) as net_billed_eur,
       coalesce(cn.credit_net_eur, 0)::numeric(14,2) as credit_net_eur,
       (coalesce(inv.net_billed_eur, 0) - coalesce(cn.credit_net_eur, 0))::numeric(14,2) as net_revenue_eur,
       (coalesce(inv.collected_eur, 0) / nullif(inv.gross_billed_eur, 0))::numeric(8,4) as collected_share
from {{ ref('fin_dim_customers') }} c
left join inv on inv.advertiser_id = c.customer_id
left join cn on cn.advertiser_id = c.customer_id
where c.ds = '{{ var("ds") }}'::date
