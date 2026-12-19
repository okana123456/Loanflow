-- Bripta only. Read-only final check for records that would otherwise be detached.
WITH loan AS (
  SELECT id FROM public.loans
  WHERE business_id='BIZ-B3F5E5D9' AND loan_no='666182'
)
SELECT 'unpaid_charges' AS record_type, count(*) AS rows,
       coalesce(sum(c.amount),0) AS amount_kes
FROM public.bripta_charges c JOIN loan l ON c.loan_id=l.id
UNION ALL
SELECT 'excess_entries', count(*), coalesce(sum(e.amount_original),0)
FROM public.bripta_excess_ledger e JOIN loan l ON e.loan_id=l.id
UNION ALL
SELECT 'sms_messages', count(*), 0
FROM public.bripta_sms_outbox s JOIN loan l ON s.loan_id=l.id
UNION ALL
SELECT 'follow_ups', count(*), 0
FROM public.loan_follow_ups f JOIN loan l ON f.loan_id=l.id
UNION ALL
SELECT 'charge_journal_entries', count(*), 0
FROM public.journal_entries j
WHERE (to_jsonb(j)->>'source_id') IN (
  SELECT c.id::text FROM public.bripta_charges c JOIN loan l ON c.loan_id=l.id
)
ORDER BY record_type;
