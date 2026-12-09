select 'pay-' || doc_id as payment_id, doc_id as invoice_id, advertiser_id, paid_date::date as paid_date,
       (net_amount_eur + vat_eur)::numeric(14,2) as paid_amount_eur, payment_method, ds
from {{ source('raw', 'billing_invoices') }}
where ds = '{{ var("ds") }}'::date and doc_type = 'invoice' and paid_date is not null
