select sku, max(category) as category, avg(unit_cost_eur)::numeric(12,4) as avg_unit_cost_eur,
       count(distinct warehouse_id) as warehouses_stocked, sum(qty_on_hand) as total_qty_on_hand, ds
from {{ ref('inv_stock_levels') }}
where ds = '{{ var("ds") }}'::date
group by sku, ds
