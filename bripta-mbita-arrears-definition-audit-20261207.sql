-- READ ONLY. Run in Bripta's Supabase SQL Editor.
-- Shows which definition could explain a different Mbita arrears figure.
with dates as (
  select (now() at time zone 'Africa/Nairobi')::date as today_ke
), schedule_amounts as (
  select s.loan_id,
    coalesce(sum(greatest(s.total_due-s.total_paid,0)) filter
      (where s.due_date<d.today_ke),0)::numeric(16,2) as past_due_kes,
    coalesce(sum(greatest(s.total_due-s.total_paid,0)) filter
      (where s.due_date=d.today_ke),0)::numeric(16,2) as due_today_kes,
    count(*) filter (where s.due_date<d.today_ke
      and s.total_due-s.total_paid>0.01) as missed_installments,
    min(s.due_date) filter (where s.due_date<d.today_ke
      and s.total_due-s.total_paid>0.01) as oldest_unpaid_due
  from public.loan_schedules s cross join dates d
  group by s.loan_id
), mbita as (
  select l.id,l.client_id,l.status,l.outstanding_balance,
    greatest(coalesce(l.arrears_amount,0),0)::numeric(16,2) as saved_arrears,
    least(greatest(l.outstanding_balance,0),coalesce(s.past_due_kes,0))::numeric(16,2) as past_due_kes,
    coalesce(s.due_today_kes,0) as due_today_kes,
    coalesce(s.missed_installments,0) as missed_installments,
    s.oldest_unpaid_due
  from public.loans l
  join public.bripta_branches b on b.id=l.branch_id and b.business_id=l.business_id
  left join schedule_amounts s on s.loan_id=l.id
  where l.business_id='BIZ-B3F5E5D9' and b.name ilike '%mbita%'
)
select metric,loan_count,client_count,amount_kes from (
  select '01 Active loans: overdue installments before today (report arrears)' as metric,
    count(*) filter (where status='active' and outstanding_balance>0.01
      and past_due_kes>0.01) as loan_count,
    count(distinct client_id) filter (where status='active' and outstanding_balance>0.01
      and past_due_kes>0.01) as client_count,
    coalesce(sum(past_due_kes) filter (where status='active'
      and outstanding_balance>0.01),0)::numeric(16,2) as amount_kes from mbita
  union all
  select '02 Active loans: saved arrears_amount',
    count(*) filter (where status='active' and outstanding_balance>0.01
      and saved_arrears>0.01),
    count(distinct client_id) filter (where status='active' and outstanding_balance>0.01
      and saved_arrears>0.01),
    coalesce(sum(saved_arrears) filter (where status='active'
      and outstanding_balance>0.01),0)::numeric(16,2) from mbita
  union all
  select '03 Active loans: installments due today, still unpaid',
    count(*) filter (where status='active' and outstanding_balance>0.01
      and due_today_kes>0.01),
    count(distinct client_id) filter (where status='active' and outstanding_balance>0.01
      and due_today_kes>0.01),
    coalesce(sum(due_today_kes) filter (where status='active'
      and outstanding_balance>0.01),0)::numeric(16,2) from mbita
  union all
  select '04 Active loans: overdue plus due today',
    count(*) filter (where status='active' and outstanding_balance>0.01
      and past_due_kes+due_today_kes>0.01),
    count(distinct client_id) filter (where status='active' and outstanding_balance>0.01
      and past_due_kes+due_today_kes>0.01),
    coalesce(sum(past_due_kes+due_today_kes) filter (where status='active'
      and outstanding_balance>0.01),0)::numeric(16,2) from mbita
  union all
  select '05 Active loans: full outstanding of clients with missed installments (PAR exposure)',
    count(*) filter (where status='active' and outstanding_balance>0.01
      and past_due_kes>0.01),
    count(distinct client_id) filter (where status='active' and outstanding_balance>0.01
      and past_due_kes>0.01),
    coalesce(sum(outstanding_balance) filter (where status='active'
      and outstanding_balance>0.01 and past_due_kes>0.01),0)::numeric(16,2) from mbita
  union all
  select '06 Loans outside active status with positive outstanding balance',
    count(*) filter (where status<>'active' and outstanding_balance>0.01),
    count(distinct client_id) filter (where status<>'active' and outstanding_balance>0.01),
    coalesce(sum(outstanding_balance) filter (where status<>'active'
      and outstanding_balance>0.01),0)::numeric(16,2) from mbita
  union all
  select '07 Loans outside active status with past-due installments',
    count(*) filter (where status<>'active' and past_due_kes>0.01),
    count(distinct client_id) filter (where status<>'active' and past_due_kes>0.01),
    coalesce(sum(past_due_kes) filter (where status<>'active'
      and past_due_kes>0.01),0)::numeric(16,2) from mbita
) x order by metric;
