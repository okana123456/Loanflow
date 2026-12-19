-- Run after using Delete on loan 666182 in the Bripta app.
SELECT
  (SELECT count(*) FROM public.loans
    WHERE business_id='BIZ-B3F5E5D9' AND loan_no='666182') AS loan_rows_remaining,
  (SELECT status FROM public.loan_applications
    WHERE business_id='BIZ-B3F5E5D9'
      AND id='25f66c9a-df2d-46e6-9041-67946d14a5cc') AS old_application_status,
  (SELECT count(*) FROM public.bripta_charges
    WHERE business_id='BIZ-B3F5E5D9'
      AND loan_id='d765e9f3-9b35-4903-a1d0-31ef2fb69901') AS old_loan_charges_remaining,
  (SELECT count(*) FROM public.loan_audit_log
    WHERE business_id='BIZ-B3F5E5D9'
      AND record_id='d765e9f3-9b35-4903-a1d0-31ef2fb69901'
      AND action='mistaken_loan_deleted') AS deletion_audit_rows;
