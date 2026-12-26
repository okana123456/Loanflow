-- Bripta only. Read-only access audit. No email, phone or password is returned.
WITH george AS (
  SELECT s.id,s.business_id,s.branch_id,s.role,s.is_active,
    s.email IS NOT NULL AND trim(s.email)<>'' AS has_login_email,
    s.auth_user_id IS NOT NULL AS linked_to_auth
  FROM public.loan_staff s
  WHERE s.business_id='BIZ-B3F5E5D9'
    AND regexp_replace(lower(trim(s.name)),'\s+',' ','g') LIKE '%george majwa%'
)
SELECT 'GEORGE ACCOUNT' AS section,
  jsonb_build_object('staff_id',g.id,'branch',b.name,'role',g.role,
    'active',g.is_active,'has_login_email',g.has_login_email,
    'linked_to_auth',g.linked_to_auth,
    'view_expenses',p.view_expenses,
    'initiate_expenses',p.initiate_expenses,
    'approve_expenses',p.approve_expenses,
    'loan_count',(SELECT count(*) FROM public.loans l
      WHERE l.business_id=g.business_id AND l.loan_officer_id=g.id),
    'active_loan_count',(SELECT count(*) FROM public.loans l
      WHERE l.business_id=g.business_id AND l.loan_officer_id=g.id AND l.status='active')) AS details
FROM george g
LEFT JOIN public.bripta_branches b ON b.id=g.branch_id
LEFT JOIN public.bripta_staff_permissions p ON p.staff_id=g.id
UNION ALL
SELECT 'EXPENSE POLICY',
  jsonb_build_object('name',pol.policyname,'command',pol.cmd,
    'permissive',pol.permissive,'rule',pol.qual,'write_rule',pol.with_check)
FROM pg_policies pol WHERE pol.schemaname='public' AND pol.tablename='bripta_expenses'
ORDER BY section;
