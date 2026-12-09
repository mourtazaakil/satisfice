select stock_key, sku, warehouse_id, category, qty_on_hand, qty_reserved, (qty_on_hand - qty_reserved) as qty_available,
       reorder_point, (qty_on_hand - qty_reserved) <= reorder_point as below_reorder_point,
       (qty_on_hand * unit_cost_eur)::numeric(16,2) as stock_value_eur, ds
from {{ ref('inv_stock_levels') }}
where ds = '{{ var("ds") }}'::date
