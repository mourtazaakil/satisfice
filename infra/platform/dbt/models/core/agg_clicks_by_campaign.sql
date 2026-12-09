select c.ds, c.campaign_id, d.advertiser_id, d.campaign_name,
       count(*) as clicks,
       sum(c.cost_eur) as click_cost_eur,
       avg(c.cost_eur)::numeric(12,6) as avg_cpc_eur,
       count(distinct c.country) as countries
from {{ ref('fact_clicks') }} c
join {{ ref('dim_campaigns') }} d on d.campaign_id = c.campaign_id and d.ds = c.ds
where c.ds = '{{ var("ds") }}'::date
group by 1, 2, 3, 4
