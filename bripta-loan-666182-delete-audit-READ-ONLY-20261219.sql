-- Run in Bripta's Supabase SQL Editor. Read only; no records are changed.
-- No client name, phone, ID number, or payment reference is returned.
WITH target AS (
  SELECT l.* FROM public.loans l
  WHERE l.business_id = 'BIZ-B3F5E5D9' AND l.loan_no = '666182'
), facts AS (
  SELECT t.id, t.application_id, t.status, t.principal_amount,
         t.disbursed_amount, t.total_paid, t.outstanding_balance,
         (SELECT count(*) FROM public.loan_repayments r WHERE r.loan_id=t.id) AS repayments,
         (SELECT coalesce(sum(r.amount),0) FROM public.loan_repayments r WHERE r.loan_id=t.id) AS repayment_kes,
         (SELECT count(*) FROM public.loan_schedules s WHERE s.loan_id=t.id) AS installments,
         (SELECT coalesce(sum(s.total_paid),0) FROM public.loan_schedules s WHERE s.loan_id=t.id) AS schedule_paid_kes,
         (SELECT count(*) FROM public.loan_penalties p WHERE p.loan_id=t.id) AS penalties,
         (SELECT count(*) FROM public.bripta_charges c WHERE c.loan_id=t.id) AS charges,
         (SELECT coalesce(sum(c.amount_paid),0) FROM public.bripta_charges c WHERE c.loan_id=t.id) AS charges_paid_kes,
         (SELECT count(*) FROM public.mpesa_callback_queue q WHERE q.loan_id=t.id) AS callback_links,
         (SELECT count(*) FROM public.journal_entries j WHERE (to_jsonb(j)->>'loan_id')=t.id::text OR (to_jsonb(j)->>'source_id')=t.id::text) AS direct_journal_rows
  FROM target t
)
SELECT 'LOAN' AS section, jsonb_build_object(
  'loan_id', id, 'application_id', application_id, 'status', status,
  'principal_kes', principal_amount, 'disbursed_kes', disbursed_amount,
  'loan_paid_kes', total_paid, 'balance_kes', outstanding_balance,
  'repayments', repayments, 'repayment_kes', repayment_kes,
  'installments', installments, 'schedule_paid_kes', schedule_paid_kes,
  'penalties', penalties, 'charges', charges, 'charges_paid_kes', charges_paid_kes,
  'callback_links', callback_links, 'direct_journal_rows', direct_journal_rows
) AS details FROM facts
UNION ALL
SELECT 'APPLICATION', jsonb_build_object('application_id',a.id,'status',a.status,
  'application_no',a.application_no)
FROM public.loan_applications a JOIN facts f ON a.id=f.application_id
UNION ALL
SELECT 'REFERENCING TABLE', jsonb_build_object(
  'table', con.conrelid::regclass::text, 'constraint', con.conname,
  'delete_rule', con.confdeltype
)
FROM pg_constraint con
WHERE con.contype='f' AND con.confrelid='public.loans'::regclass
ORDER BY section;
