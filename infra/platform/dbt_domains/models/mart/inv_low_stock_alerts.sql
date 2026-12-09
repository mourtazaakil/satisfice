select s.ds, s.stock_key, s.sku, s.warehouse_id, s.category, s.qty_available, s.reorder_point,
       coalesce(po.qty_outstanding, 0) as qty_on_order
from {{ ref('inv_fact_stock_snapshot') }} s
left join (
    select sku, warehouse_id, sum(qty_outstanding) as qty_outstanding
    from {{ ref('inv_fact_purchase_orders') }} where ds = '{{ var("ds") }}'::date group by 1, 2
) po on po.sku = s.sku and po.warehouse_id = s.warehouse_id
where s.ds = '{{ var("ds") }}'::date and s.below_reorder_point
