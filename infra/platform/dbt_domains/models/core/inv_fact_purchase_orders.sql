select po_line_id, po_id, supplier_id, sku, warehouse_id, qty_ordered, qty_received, (qty_ordered - qty_received) as qty_outstanding,
       ((qty_ordered - qty_received) * unit_cost_eur)::numeric(16,2) as outstanding_value_eur,
       order_date, expected_date, (expected_date - order_date) as promised_lead_days, status, buyer, ds
from {{ ref('inv_purchase_orders') }}
where ds = '{{ var("ds") }}'::date
