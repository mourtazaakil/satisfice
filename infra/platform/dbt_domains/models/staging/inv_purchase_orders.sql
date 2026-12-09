select po_line_id, po_id, supplier_id, sku, warehouse_id, qty_ordered::int as qty_ordered,
       qty_received::int as qty_received, unit_cost_eur::numeric(12,4) as unit_cost_eur,
       order_date::date as order_date, expected_date::date as expected_date, status, buyer, ds
from {{ source('raw', 'purchase_orders') }}
where ds = '{{ var("ds") }}'::date
