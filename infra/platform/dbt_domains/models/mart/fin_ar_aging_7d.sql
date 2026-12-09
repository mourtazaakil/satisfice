select '{{ var("ds") }}'::date as ds, c.customer_id as advertiser_id,
       coalesce(sum(i.gross_amount_eur) filter (where '{{ var("ds") }}'::date - i.ds <= 1), 0)::numeric(14,2) as open_0_1d_eur,
       coalesce(sum(i.gross_amount_eur) filter (where '{{ var("ds") }}'::date - i.ds between 2 and 3), 0)::numeric(14,2) as open_2_3d_eur,
       coalesce(sum(i.gross_amount_eur) filter (where '{{ var("ds") }}'::date - i.ds >= 4), 0)::numeric(14,2) as open_4_7d_eur
from {{ ref('fin_dim_customers') }} c
left join {{ ref('fin_fact_invoices') }} i
       on i.advertiser_id = c.customer_id and not i.is_paid and i.ds between '{{ var("ds") }}'::date - 6 and '{{ var("ds") }}'::date
where c.ds = '{{ var("ds") }}'::date
group by c.customer_id
