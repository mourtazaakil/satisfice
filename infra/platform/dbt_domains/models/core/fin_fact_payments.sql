select p.payment_id, p.invoice_id, p.advertiser_id, p.paid_date, p.paid_amount_eur, p.payment_method,
       (p.paid_date - i.issue_date) as days_to_pay, i.sales_region, p.ds
from {{ ref('fin_payments') }} p
join {{ ref('fin_invoices') }} i on i.invoice_id = p.invoice_id and i.ds = p.ds
where p.ds = '{{ var("ds") }}'::date
