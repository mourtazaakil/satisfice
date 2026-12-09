{#- Fails when the row count of the ds partition deviates more than `tolerance` (a fraction) from the
    median row count of the previous `lookback` partitions. Passes when there is no history.
    Defaults: a one-week window, so a weekly pattern alone cannot trip the test; the median keeps a few outlier
    days from moving the baseline; 30% sits well above normal day-to-day variation and still flags large shifts. -#}
{% test row_count_within_median(model, ds_column='ds', lookback=7, tolerance=0.3) %}
with counts as (
    select {{ ds_column }} as ds, count(*) as n from {{ model }} group by 1
),
cur as (
    select coalesce((select n from counts where ds = '{{ var("ds") }}'::date), 0) as n
),
hist as (
    select n from counts where ds < '{{ var("ds") }}'::date order by ds desc limit {{ lookback }}
),
med as (
    select percentile_cont(0.5) within group (order by n) as median_n, count(*) as partitions from hist
)
select cur.n as row_count, med.median_n, med.partitions
from cur, med
where med.partitions > 0
  and abs(cur.n - med.median_n) > {{ tolerance }} * med.median_n
{% endtest %}
