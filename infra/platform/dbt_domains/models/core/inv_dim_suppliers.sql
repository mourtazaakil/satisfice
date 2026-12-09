select supplier_id, count(*) as po_lines, count(distinct po_id) as purchase_orders,
       sum(outstanding_value_eur)::numeric(16,2) as outstanding_value_eur,
       avg(promised_lead_days)::numeric(8,2) as avg_promised_lead_days, ds
from {{ ref('inv_fact_purchase_orders') }}
where ds = '{{ var("ds") }}'::date
group by supplier_id, ds
