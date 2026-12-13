-- Bripta repayment history: page authorized reads without repeating RLS role
-- checks for every historical payment. No payment or accounting row changes.
-- Run once in Bripta's Supabase SQL Editor. Safe to run again.
begin;

create index if not exists bripta_repayments_business_page_idx
  on public.loan_repayments (business_id,id);
create index if not exists bripta_repayments_business_branch_page_idx
  on public.loan_repayments (business_id,branch_id,id);

create or replace function public.bripta_manager_repayment_page(
  p_branch uuid default null,
  p_after uuid default null,
  p_since timestamptz default null,
  p_limit integer default 500
) returns jsonb
language plpgsql stable security definer set search_path=pg_catalog as $$
declare
  actor public.loan_staff%rowtype;
  roles text[];
  effective_branch uuid;
  result_rows jsonb;
  page_size integer:=least(greatest(coalesce(p_limit,500),1),500);
begin
  if auth.uid() is null then
    raise exception 'Sign in required' using errcode='42501';
  end if;
  select s.* into actor from public.loan_staff s
    where s.business_id='BIZ-B3F5E5D9' and coalesce(s.is_active,true)
      and (s.auth_user_id=auth.uid() or (
        nullif(trim(auth.jwt()->>'email'),'') is not null
        and lower(trim(s.email))=lower(trim(auth.jwt()->>'email'))))
    order by (s.auth_user_id=auth.uid()) desc nulls last,s.id limit 1;
  roles:=regexp_split_to_array(lower(trim(coalesce(actor.role,''))),'\s*,\s*');
  if actor.id is null or not ('admin'=any(roles) or 'branch_manager'=any(roles)) then
    raise exception 'Bripta manager access required' using errcode='42501';
  end if;
  if 'admin'=any(roles) then
    effective_branch:=p_branch;
  else
    if actor.branch_id is null or (p_branch is not null and p_branch<>actor.branch_id) then
      raise exception 'Branch access denied' using errcode='42501';
    end if;
    effective_branch:=actor.branch_id;
  end if;
  if effective_branch is not null and not exists (
    select 1 from public.bripta_branches b
      where b.id=effective_branch and b.business_id=actor.business_id
  ) then raise exception 'Invalid Bripta branch' using errcode='42501'; end if;

  if effective_branch is null then
    select coalesce(jsonb_agg(to_jsonb(page) order by page.id),'[]'::jsonb)
      into result_rows from (
        select r.* from public.loan_repayments r
          where r.business_id=actor.business_id
            and (p_after is null or r.id>p_after)
            and (p_since is null or r.created_at>=p_since)
          order by r.id limit page_size
      ) page;
  else
    select coalesce(jsonb_agg(to_jsonb(page) order by page.id),'[]'::jsonb)
      into result_rows from (
        select r.* from public.loan_repayments r
          where r.business_id=actor.business_id and r.branch_id=effective_branch
            and (p_after is null or r.id>p_after)
            and (p_since is null or r.created_at>=p_since)
          order by r.id limit page_size
      ) page;
  end if;
  return jsonb_build_object('rows',result_rows,'staff_id',actor.id,
    'next_after',case when jsonb_array_length(result_rows)=page_size
      then result_rows->(page_size-1)->>'id' else null end);
end $$;

revoke all on function public.bripta_manager_repayment_page(uuid,uuid,timestamptz,integer) from public,anon;
grant execute on function public.bripta_manager_repayment_page(uuid,uuid,timestamptz,integer) to authenticated;
notify pgrst,'reload schema';
commit;

select
  to_regprocedure('public.bripta_manager_repayment_page(uuid,uuid,timestamp with time zone,integer)') is not null as paged_repayments_ready,
  has_function_privilege('authenticated','public.bripta_manager_repayment_page(uuid,uuid,timestamptz,integer)','EXECUTE') as staff_can_call,
  not has_function_privilege('anon','public.bripta_manager_repayment_page(uuid,uuid,timestamptz,integer)','EXECUTE') as anonymous_blocked;
