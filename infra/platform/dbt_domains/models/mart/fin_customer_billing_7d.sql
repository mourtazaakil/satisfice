select '{{ var("ds") }}'::date as ds, c.customer_id as advertiser_id, c.active_campaigns,
       count(i.invoice_id) as invoices_7d, coalesce(sum(i.gross_amount_eur), 0)::numeric(14,2) as gross_billed_7d_eur
from {{ ref('fin_dim_customers') }} c
left join {{ ref('fin_fact_invoices') }} i on i.advertiser_id = c.customer_id and i.ds between '{{ var("ds") }}'::date - 6 and '{{ var("ds") }}'::date
where c.ds = '{{ var("ds") }}'::date
group by c.customer_id, c.active_campaigns
