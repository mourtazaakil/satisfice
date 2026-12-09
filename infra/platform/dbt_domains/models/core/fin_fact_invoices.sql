select invoice_id, advertiser_id, issue_date, due_date, (due_date - issue_date) as payment_terms_days,
       net_amount_eur, vat_eur, gross_amount_eur, currency, (paid_date is not null) as is_paid, paid_date,
       payment_method, sales_region, ds
from {{ ref('fin_invoices') }}
where ds = '{{ var("ds") }}'::date
