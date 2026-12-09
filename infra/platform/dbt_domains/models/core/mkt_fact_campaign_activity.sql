select c.campaign_id, c.advertiser_id, c.campaign_name, c.status, coalesce(i.impressions, 0) as impressions,
       coalesce(k.clicks, 0) as clicks,
       (coalesce(k.clicks, 0)::numeric / nullif(i.impressions, 0))::numeric(12,6) as ctr,
       (coalesce(i.impression_cost_eur, 0) + coalesce(k.click_cost_eur, 0))::numeric(14,4) as ad_cost_eur, c.ds
from {{ ref('mkt_campaign_catalog') }} c
left join {{ ref('mkt_impression_activity') }} i on i.campaign_id = c.campaign_id and i.ds = c.ds
left join {{ ref('mkt_click_activity') }} k on k.campaign_id = c.campaign_id and k.ds = c.ds
where c.ds = '{{ var("ds") }}'::date
