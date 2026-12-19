-- Bripta: atomic, admin-only removal of a loan entered by mistake.
-- Use only after confirming that no money was handed over (or it was fully returned).
-- Existing payments, fee settlements, messages, follow-ups, excess and journal entries block removal.
BEGIN;

CREATE OR REPLACE FUNCTION public.bripta_delete_unpaid_loan(p_loan_id uuid, p_reason text)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
DECLARE
  v_loan public.loans%ROWTYPE;
  v_app public.loan_applications%ROWTYPE;
  v_staff public.loan_staff%ROWTYPE;
  v_count bigint;
  v_charge_ids uuid[];
BEGIN
  IF auth.uid() IS NULL OR NOT public.bripta_has_role('admin') THEN
    RAISE EXCEPTION 'Only an active Bripta admin can remove a mistaken loan';
  END IF;
  IF length(trim(coalesce(p_reason,''))) < 5 THEN
    RAISE EXCEPTION 'Enter a reason of at least five characters';
  END IF;
  SELECT * INTO v_staff FROM public.bripta_current_staff();
  SELECT * INTO v_loan FROM public.loans
    WHERE id=p_loan_id AND business_id='BIZ-B3F5E5D9' FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION 'Bripta loan was not found'; END IF;

  IF coalesce(v_loan.total_paid,0)<>0 THEN
    RAISE EXCEPTION 'This loan has recorded payments. Reconcile it instead of deleting it';
  END IF;
  SELECT count(*) INTO v_count FROM public.loan_repayments WHERE loan_id=p_loan_id;
  IF v_count<>0 THEN RAISE EXCEPTION 'This loan has repayment records and cannot be deleted'; END IF;
  SELECT count(*) INTO v_count FROM public.loan_schedules
    WHERE loan_id=p_loan_id AND coalesce(total_paid,0)<>0;
  IF v_count<>0 THEN RAISE EXCEPTION 'This loan has paid installments and cannot be deleted'; END IF;
  SELECT count(*) INTO v_count FROM public.loan_penalties WHERE loan_id=p_loan_id;
  IF v_count<>0 THEN RAISE EXCEPTION 'This loan has penalties. Review them before removal'; END IF;
  SELECT count(*) INTO v_count FROM public.mpesa_callback_queue WHERE loan_id=p_loan_id;
  IF v_count<>0 THEN RAISE EXCEPTION 'This loan has linked M-Pesa payments and cannot be deleted'; END IF;
  SELECT count(*) INTO v_count FROM public.bripta_excess_ledger WHERE loan_id=p_loan_id;
  IF v_count<>0 THEN RAISE EXCEPTION 'This loan has linked excess payments and cannot be deleted'; END IF;
  SELECT count(*) INTO v_count FROM public.bripta_sms_outbox WHERE loan_id=p_loan_id;
  IF v_count<>0 THEN RAISE EXCEPTION 'This loan has queued or sent SMS. Review them before removal'; END IF;
  SELECT count(*) INTO v_count FROM public.loan_follow_ups WHERE loan_id=p_loan_id;
  IF v_count<>0 THEN RAISE EXCEPTION 'This loan has follow-up records. Review them before removal'; END IF;
  SELECT count(*) INTO v_count FROM public.journal_entries j
    WHERE (to_jsonb(j)->>'loan_id')=p_loan_id::text
       OR (to_jsonb(j)->>'source_id')=p_loan_id::text;
  IF v_count<>0 THEN RAISE EXCEPTION 'This loan has accounting entries and cannot be deleted'; END IF;

  SELECT coalesce(array_agg(id),'{}'::uuid[]) INTO v_charge_ids
    FROM public.bripta_charges WHERE loan_id=p_loan_id;
  SELECT count(*) INTO v_count FROM public.bripta_charges
    WHERE loan_id=p_loan_id AND
      (source<>'system' OR status<>'pending' OR coalesce(amount_paid,0)<>0);
  IF v_count<>0 THEN RAISE EXCEPTION 'This loan has settled or manually entered charges. Review them before removal'; END IF;
  SELECT count(*) INTO v_count FROM public.journal_entries j
    WHERE (to_jsonb(j)->>'source_id')=ANY(
      SELECT unnest(v_charge_ids)::text
    );
  IF v_count<>0 THEN RAISE EXCEPTION 'This loan has charge accounting entries. Review them before removal'; END IF;
  SELECT count(*) INTO v_count FROM public.bripta_excess_allocations a
    WHERE a.charge_id=ANY(v_charge_ids);
  IF v_count<>0 THEN RAISE EXCEPTION 'This loan has charge allocations. Review them before removal'; END IF;

  IF v_loan.application_id IS NOT NULL THEN
    SELECT * INTO v_app FROM public.loan_applications
      WHERE id=v_loan.application_id AND business_id='BIZ-B3F5E5D9' FOR UPDATE;
    IF NOT FOUND OR v_app.status<>'disbursed' THEN
      RAISE EXCEPTION 'Linked application is not in its expected disbursed state';
    END IF;
  END IF;

  -- All changes below are one transaction. Any foreign-key or trigger error rolls them all back.
  DELETE FROM public.bripta_charges WHERE loan_id=p_loan_id;
  DELETE FROM public.loan_schedules WHERE loan_id=p_loan_id;
  DELETE FROM public.loans WHERE id=p_loan_id AND business_id='BIZ-B3F5E5D9';
  IF NOT FOUND THEN RAISE EXCEPTION 'Loan removal could not be confirmed'; END IF;
  IF v_loan.application_id IS NOT NULL THEN
    UPDATE public.loan_applications
       SET status='rejected', rejection_reason='Mistaken loan removed: '||trim(p_reason),
           reviewed_by=v_staff.id, reviewed_at=now()
     WHERE id=v_loan.application_id AND business_id='BIZ-B3F5E5D9';
    IF NOT FOUND THEN RAISE EXCEPTION 'Application could not be released'; END IF;
  END IF;
  INSERT INTO public.loan_audit_log
    (business_id,user_id,action,table_name,record_id,old_value,new_value)
  VALUES
    ('BIZ-B3F5E5D9',v_staff.id,'mistaken_loan_deleted','loans',p_loan_id,
     jsonb_build_object('loan_no',v_loan.loan_no,'application_id',v_loan.application_id,
       'principal_amount',v_loan.principal_amount,'total_payable',v_loan.total_payable),
     jsonb_build_object('reason',trim(p_reason),'application_released',v_loan.application_id IS NOT NULL));

  RETURN jsonb_build_object('deleted',true,'loan_no',v_loan.loan_no,
    'application_released',v_loan.application_id IS NOT NULL);
END;
$$;

REVOKE ALL ON FUNCTION public.bripta_delete_unpaid_loan(uuid,text) FROM PUBLIC, anon;
GRANT EXECUTE ON FUNCTION public.bripta_delete_unpaid_loan(uuid,text) TO authenticated;
COMMIT;

SELECT to_regprocedure('public.bripta_delete_unpaid_loan(uuid,text)') IS NOT NULL AS loan_delete_ready;
