with open_inv as (
    select advertiser_id, count(*) as open_invoices, sum(gross_amount_eur) as open_gross_eur
    from {{ ref('fin_fact_invoices') }} where ds = '{{ var("ds") }}'::date and not is_paid group by 1
),
cn as (
    select advertiser_id, sum(credit_gross_eur) as credit_gross_eur
    from {{ ref('fin_fact_credit_notes') }} where ds = '{{ var("ds") }}'::date group by 1
)
select c.customer_id as advertiser_id, coalesce(o.open_invoices, 0) as open_invoices,
       coalesce(o.open_gross_eur, 0)::numeric(14,2) as open_gross_eur,
       coalesce(cn.credit_gross_eur, 0)::numeric(14,2) as credits_eur,
       (coalesce(o.open_gross_eur, 0) - coalesce(cn.credit_gross_eur, 0))::numeric(14,2) as net_exposure_eur, c.ds
from {{ ref('fin_dim_customers') }} c
left join open_inv o on o.advertiser_id = c.customer_id
left join cn on cn.advertiser_id = c.customer_id
where c.ds = '{{ var("ds") }}'::date
