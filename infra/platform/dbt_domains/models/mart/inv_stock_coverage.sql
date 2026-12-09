select w.ds, w.warehouse_id, w.skus_stocked, w.total_units, w.stock_value_eur,
       count(*) filter (where s.below_reorder_point) as skus_below_reorder,
       (count(*) filter (where s.below_reorder_point)::numeric / nullif(count(*), 0))::numeric(8,4) as share_below_reorder
from {{ ref('inv_dim_warehouses') }} w
join {{ ref('inv_fact_stock_snapshot') }} s on s.warehouse_id = w.warehouse_id and s.ds = w.ds
where w.ds = '{{ var("ds") }}'::date
group by w.ds, w.warehouse_id, w.skus_stocked, w.total_units, w.stock_value_eur
