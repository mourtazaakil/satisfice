select sku || '/' || warehouse_id as stock_key, sku, warehouse_id, category, qty_on_hand::int as qty_on_hand,
       qty_reserved::int as qty_reserved, reorder_point::int as reorder_point,
       unit_cost_eur::numeric(12,4) as unit_cost_eur, snapshot_time::timestamp as snapshot_time, ds
from {{ source('raw', 'stock_levels') }}
where ds = '{{ var("ds") }}'::date
