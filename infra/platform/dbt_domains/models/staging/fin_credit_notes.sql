select doc_id as credit_note_id, advertiser_id, issue_date::date as issue_date,
       (-net_amount_eur)::numeric(14,2) as credit_amount_eur, (-vat_eur)::numeric(14,2) as credit_vat_eur,
       sales_region, ds
from {{ source('raw', 'billing_invoices') }}
where ds = '{{ var("ds") }}'::date and doc_type = 'credit_note'
