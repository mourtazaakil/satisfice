select p.ds, k.category, count(*) as open_po_lines, sum(p.outstanding_value_eur)::numeric(16,2) as outstanding_value_eur
from {{ ref('inv_fact_purchase_orders') }} p
join {{ ref('inv_dim_skus') }} k on k.sku = p.sku and k.ds = p.ds
where p.ds = '{{ var("ds") }}'::date and p.qty_outstanding > 0
group by p.ds, k.category
