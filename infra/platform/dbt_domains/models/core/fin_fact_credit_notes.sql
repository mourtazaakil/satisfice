select credit_note_id, advertiser_id, issue_date, credit_amount_eur, credit_vat_eur,
       (credit_amount_eur + credit_vat_eur)::numeric(14,2) as credit_gross_eur, sales_region, ds
from {{ ref('fin_credit_notes') }}
where ds = '{{ var("ds") }}'::date
