select su.ds, su.supplier_id, su.po_lines, su.outstanding_value_eur, su.avg_promised_lead_days,
       (sum(p.qty_received)::numeric / nullif(sum(p.qty_ordered), 0))::numeric(8,4) as fill_rate
from {{ ref('inv_dim_suppliers') }} su
join {{ ref('inv_fact_purchase_orders') }} p on p.supplier_id = su.supplier_id and p.ds = su.ds
where su.ds = '{{ var("ds") }}'::date
group by su.ds, su.supplier_id, su.po_lines, su.outstanding_value_eur, su.avg_promised_lead_days
