select ds, payment_method, count(*) as payments, sum(paid_amount_eur)::numeric(14,2) as collected_eur,
       avg(days_to_pay)::numeric(8,2) as avg_days_to_pay
from {{ ref('fin_fact_payments') }}
where ds = '{{ var("ds") }}'::date
group by ds, payment_method
