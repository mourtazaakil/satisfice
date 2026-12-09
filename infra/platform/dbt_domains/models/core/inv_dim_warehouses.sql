select warehouse_id, count(distinct sku) as skus_stocked, sum(qty_on_hand) as total_units,
       sum(stock_value_eur)::numeric(16,2) as stock_value_eur, ds
from {{ ref('inv_fact_stock_snapshot') }}
where ds = '{{ var("ds") }}'::date
group by warehouse_id, ds
