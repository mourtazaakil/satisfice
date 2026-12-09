select '{{ var("ds") }}'::date as ds, k.advertiser_id, k.click_cost_eur, coalesce(r.net_billed_eur, 0) as net_billed_eur,
       (coalesce(r.net_billed_eur, 0) - k.click_cost_eur)::numeric(14,2) as billed_minus_delivered_eur,
       (coalesce(r.net_billed_eur, 0) / nullif(k.click_cost_eur, 0))::numeric(10,4) as billed_to_delivered_ratio
from {{ ref('fin_advertiser_billing_kpis') }} k
left join {{ ref('fin_revenue_daily') }} r on r.advertiser_id = k.advertiser_id and r.ds = k.ds
where k.ds = '{{ var("ds") }}'::date
