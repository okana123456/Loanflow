-- Run once in Bripta's Supabase SQL Editor after bripta-fixes-20261202-run-once.sql.
-- A callback can insert a repayment before it updates the loan. This trigger
-- stores the post-payment balance in the SAME transaction as that loan update,
-- so an SMS claim cannot observe a stale balance.
begin;

create or replace function public.bripta_stamp_repayment_sms_balance()
returns trigger
language plpgsql
security definer
set search_path = ''
as $$
declare
  v_paid_delta numeric(14,2);
  v_candidates uuid[];
begin
  if new.business_id <> 'BIZ-B3F5E5D9' then
    return new;
  end if;
  v_paid_delta := pg_catalog.round(coalesce(new.total_paid,0)::numeric - coalesce(old.total_paid,0)::numeric, 2);
  if v_paid_delta <= 0 or new.outstanding_balance is null or new.outstanding_balance < 0 then
    return new;
  end if;

  -- Match only a recent, uniquely identifiable repayment whose loan portion
  -- equals this loan's change in total paid. Ambiguous cases remain queued.
  select pg_catalog.array_agg(candidate.id) into v_candidates
  from (
    select r.id
    from public.loan_repayments r
    join public.bripta_sms_outbox o on o.repayment_id = r.id
    where r.loan_id = new.id
      and r.business_id = new.business_id
      and r.sms_balance_after is null
      and r.created_at >= pg_catalog.now() - interval '10 minutes'
      and pg_catalog.abs(coalesce(r.loan_portion,0)::numeric - v_paid_delta) <= 0.01
      and o.status in ('queued','blocked_no_credit','failed')
    order by r.created_at desc
    limit 2
  ) candidate;

  if pg_catalog.cardinality(v_candidates) = 1 then
    update public.loan_repayments
    set sms_balance_after = pg_catalog.round(new.outstanding_balance::numeric, 2)
    where id = v_candidates[1] and sms_balance_after is null;
  end if;
  return new;
end;
$$;

revoke all on function public.bripta_stamp_repayment_sms_balance() from public,anon,authenticated;
drop trigger if exists trg_bripta_stamp_repayment_sms_balance on public.loans;
create trigger trg_bripta_stamp_repayment_sms_balance
after update of total_paid, outstanding_balance on public.loans
for each row execute function public.bripta_stamp_repayment_sms_balance();

commit;

select exists (
  select 1 from pg_trigger
  where tgname = 'trg_bripta_stamp_repayment_sms_balance' and not tgisinternal
) as sms_loan_update_trigger_present;
