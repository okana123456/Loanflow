-- Bripta only. Keep George's Mbita manager and portfolio roles while denying Expenses.
-- Run the whole file in Bripta's Supabase SQL Editor after reviewing the read-only audit.
BEGIN;

-- A hidden menu is insufficient: expense rows must also be protected in the database.
DROP POLICY IF EXISTS bripta_expenses_permission_boundary ON public.bripta_expenses;
CREATE POLICY bripta_expenses_permission_boundary ON public.bripta_expenses
  AS RESTRICTIVE FOR SELECT TO authenticated
  USING (public.bripta_has_permission('view_expenses'));

CREATE OR REPLACE FUNCTION public.bripta_expense_write_permission_guard()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=public,pg_temp AS $$
BEGIN
  IF auth.uid() IS NOT NULL AND NOT public.bripta_has_permission('view_expenses') THEN
    RAISE EXCEPTION 'Expense access is not permitted';
  END IF;
  IF tg_op='DELETE' THEN RETURN OLD; END IF;
  RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION public.bripta_expense_write_permission_guard() FROM PUBLIC,anon,authenticated;
DROP TRIGGER IF EXISTS bripta_expense_write_permission_guard_trg ON public.bripta_expenses;
CREATE TRIGGER bripta_expense_write_permission_guard_trg
  BEFORE INSERT OR UPDATE OR DELETE ON public.bripta_expenses
  FOR EACH ROW EXECUTE FUNCTION public.bripta_expense_write_permission_guard();

DO $$
DECLARE
  v_staff public.loan_staff%ROWTYPE;
  v_count integer;
  v_roles text;
BEGIN
  SELECT count(*) INTO v_count
  FROM public.loan_staff s JOIN public.bripta_branches b ON b.id=s.branch_id
  WHERE s.business_id='BIZ-B3F5E5D9'
    AND regexp_replace(lower(trim(s.name)),'\s+',' ','g')='george majwa'
    AND b.name ILIKE '%mbita%';
  IF v_count<>1 THEN RAISE EXCEPTION 'Expected one George Majwa in Mbita, found %',v_count; END IF;
  SELECT s.* INTO v_staff
  FROM public.loan_staff s JOIN public.bripta_branches b ON b.id=s.branch_id
  WHERE s.business_id='BIZ-B3F5E5D9'
    AND regexp_replace(lower(trim(s.name)),'\s+',' ','g')='george majwa'
    AND b.name ILIKE '%mbita%'
  FOR UPDATE OF s;
  IF v_staff.is_active IS DISTINCT FROM true THEN
    RAISE EXCEPTION 'George is not an active staff account; review before changing permissions';
  END IF;
  IF NOT ('branch_manager'=ANY(regexp_split_to_array(lower(coalesce(v_staff.role,'')),'\s*,\s*'))) THEN
    RAISE EXCEPTION 'George is not saved as a branch manager; review his roles first';
  END IF;
  -- He must not need administrator access to use his manager account.
  SELECT string_agg(trim(role_name),',' ORDER BY ord) INTO v_roles
  FROM unnest(regexp_split_to_array(v_staff.role,'\s*,\s*')) WITH ORDINALITY AS x(role_name,ord)
  WHERE lower(trim(role_name))<>'admin' AND trim(role_name)<>'';
  IF v_roles IS NULL THEN RAISE EXCEPTION 'George would have no role after removing admin'; END IF;
  IF v_roles IS DISTINCT FROM v_staff.role THEN
    UPDATE public.loan_staff SET role=v_roles WHERE id=v_staff.id;
  END IF;
  INSERT INTO public.bripta_staff_permissions
    (staff_id,business_id,branch_id,view_expenses,initiate_expenses,approve_expenses)
  VALUES (v_staff.id,v_staff.business_id,v_staff.branch_id,false,false,false)
  ON CONFLICT (staff_id) DO UPDATE
    SET view_expenses=false,initiate_expenses=false,approve_expenses=false,
        updated_at=now();
END $$;
COMMIT;

SELECT s.id AS staff_id,s.role,b.name AS branch,s.is_active,
       p.view_expenses,p.initiate_expenses,p.approve_expenses,
       EXISTS(SELECT 1 FROM pg_policies pol
              WHERE pol.schemaname='public' AND pol.tablename='bripta_expenses'
                AND pol.policyname='bripta_expenses_permission_boundary') AS expense_read_boundary_ready
FROM public.loan_staff s
JOIN public.bripta_branches b ON b.id=s.branch_id
JOIN public.bripta_staff_permissions p ON p.staff_id=s.id
WHERE s.business_id='BIZ-B3F5E5D9'
  AND regexp_replace(lower(trim(s.name)),'\s+',' ','g')='george majwa'
  AND b.name ILIKE '%mbita%';
