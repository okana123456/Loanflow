-- Bripta Accounting: aggregate repayment history in Postgres so All Time does
-- not transfer thousands of individual payments through PostgREST/RLS.
-- Read-only function. Run once in Bripta's Supabase SQL Editor before deploying
-- the matching website change.
begin;

create or replace function public.bripta_accounting_repayment_summary(
  p_start date, p_end date, p_branch uuid default null
)
returns jsonb language plpgsql stable security definer set search_path=pg_catalog as $$
declare
  actor public.loan_staff%rowtype;
  roles text[];
  branch uuid;
  summary jsonb;
  payment_count bigint;
  approved_expenses numeric;
begin
  if auth.uid() is null then raise exception 'Sign in required' using errcode='42501'; end if;
  if p_start is null or p_end is null or p_start>p_end then
    raise exception 'Choose a valid date range' using errcode='22023';
  end if;
  select s.* into actor from public.loan_staff s
    where s.business_id='BIZ-B3F5E5D9' and coalesce(s.is_active,true)
      and (s.auth_user_id=auth.uid() or
        (nullif(trim(auth.jwt()->>'email'),'') is not null and
         lower(trim(s.email))=lower(trim(auth.jwt()->>'email'))))
    order by (s.auth_user_id=auth.uid()) desc nulls last,s.id limit 1;
  roles:=regexp_split_to_array(lower(trim(coalesce(actor.role,''))),'\s*,\s*');
  if actor.id is null or not ('admin'=any(roles) or 'branch_manager'=any(roles) or exists(
    select 1 from public.bripta_staff_permissions p
      where p.staff_id=actor.id and p.business_id=actor.business_id and p.view_accounting
  )) then raise exception 'Accounting permission required' using errcode='42501'; end if;
  if 'admin'=any(roles) then branch:=p_branch;
  else
    if actor.branch_id is null or (p_branch is not null and p_branch<>actor.branch_id) then
      raise exception 'Branch access is not permitted' using errcode='42501';
    end if;
    branch:=actor.branch_id;
  end if;
  if branch is not null and not exists(
    select 1 from public.bripta_branches b where b.id=branch and b.business_id=actor.business_id
  ) then raise exception 'Invalid Bripta branch' using errcode='42501'; end if;

  with payment_parts as (
    select l.loan_officer_id, coalesce(l.branch_id,r.branch_id) as branch_id,
      coalesce(r.loan_portion,r.amount,0) as loan_cash,
      coalesce(r.penalty_portion,0) as penalty_cash,
      case when coalesce(r.interest_portion,0)>0 then r.interest_portion
        when coalesce(l.total_payable,0)>0 and coalesce(l.total_interest,0)>0 then
          round(greatest(0,coalesce(r.loan_portion,r.amount,0)-coalesce(r.penalty_portion,0))
            * l.total_interest/l.total_payable,2)
        else 0 end as interest_cash
    from public.loan_repayments r
    left join public.loans l on l.id=r.loan_id and l.business_id=r.business_id
    where r.business_id=actor.business_id and (branch is null or r.branch_id=branch)
      and r.payment_date >= (p_start::timestamp at time zone 'Africa/Nairobi')
      and r.payment_date < ((p_end+1)::timestamp at time zone 'Africa/Nairobi')
  ), officer_totals as (
    select loan_officer_id,branch_id,count(*) as repayment_count,
      sum(interest_cash) as interest_collected,
      sum(penalty_cash) as penalties_collected,
      sum(greatest(0,loan_cash-interest_cash-penalty_cash)) as principal_recovered
    from payment_parts group by loan_officer_id,branch_id
  )
  select coalesce(jsonb_agg(to_jsonb(o) order by o.branch_id,o.loan_officer_id),'[]'::jsonb),
    coalesce(sum(o.repayment_count),0)
    into summary,payment_count from officer_totals o;
  select coalesce(sum(e.amount),0) into approved_expenses
    from public.bripta_expenses e
    where e.business_id=actor.business_id and (branch is null or e.branch_id=branch)
      and e.status in ('approved','paid') and e.expense_date between p_start and p_end;
  return jsonb_build_object('rows',summary,'repayment_count',payment_count,
    'approved_expenses',approved_expenses);
end $$;

revoke all on function public.bripta_accounting_repayment_summary(date,date,uuid) from public,anon;
grant execute on function public.bripta_accounting_repayment_summary(date,date,uuid) to authenticated;
notify pgrst,'reload schema';
commit;

select to_regprocedure('public.bripta_accounting_repayment_summary(date,date,uuid)') is not null
  as accounting_repayment_summary_ready;
