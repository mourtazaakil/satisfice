select doc_id as invoice_id, advertiser_id, issue_date::date as issue_date, due_date::date as due_date,
       net_amount_eur::numeric(14,2) as net_amount_eur, vat_rate::numeric(5,4) as vat_rate,
       vat_eur::numeric(14,2) as vat_eur, (net_amount_eur + vat_eur)::numeric(14,2) as gross_amount_eur,
       currency, payment_status, paid_date::date as paid_date, payment_method, sales_region, ds
from {{ source('raw', 'billing_invoices') }}
where ds = '{{ var("ds") }}'::date and doc_type = 'invoice'
