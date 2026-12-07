-- READ ONLY. Bripta project only. Check the seven Mbita schedule mismatches
-- and any loan whose saved arrears differ from its past-due installments.
with params as (
  select (now() at time zone 'Africa/Nairobi')::date as today_ke
), schedule_totals as (
  select s.loan_id,count(*) as installment_rows,
    sum(s.total_due)::numeric(16,2) as scheduled_total,
    sum(s.total_paid)::numeric(16,2) as scheduled_paid,
    coalesce(sum(greatest(0,s.total_due-s.total_paid)) filter
      (where s.due_date<p.today_ke),0)::numeric(16,2) as past_due_unpaid,
    min(s.due_date) filter (where s.due_date<p.today_ke
      and s.total_due-s.total_paid>0.01) as oldest_unpaid_due
  from public.loan_schedules s cross join params p
  group by s.loan_id
), rows as (
  select l.loan_no,coalesce(st.name,'UNASSIGNED') as officer,
    l.outstanding_balance::numeric(16,2) as loan_balance,
    least(greatest(l.outstanding_balance,0),greatest(coalesce(l.arrears_amount,0),0))::numeric(16,2) as saved_arrears,
    least(greatest(l.outstanding_balance,0),coalesce(s.past_due_unpaid,0))::numeric(16,2) as schedule_arrears,
    l.overdue_days,s.oldest_unpaid_due,l.term_weeks,
    coalesce(s.installment_rows,0) as installment_rows,
    l.total_payable::numeric(16,2) as loan_total,
    coalesce(s.scheduled_total,0) as scheduled_total,
    l.total_paid::numeric(16,2) as loan_paid,
    coalesce(s.scheduled_paid,0) as scheduled_paid
  from public.loans l
  join public.bripta_branches b on b.id=l.branch_id and b.business_id=l.business_id
  left join public.loan_staff st on st.id=l.loan_officer_id and st.business_id=l.business_id
  left join schedule_totals s on s.loan_id=l.id
  where l.business_id='BIZ-B3F5E5D9' and b.name ilike '%mbita%'
    and l.status='active' and l.outstanding_balance>0.01
)
select loan_no,officer,loan_balance,saved_arrears,schedule_arrears,
  (schedule_arrears-saved_arrears)::numeric(16,2) as arrears_difference,
  overdue_days,oldest_unpaid_due,term_weeks,installment_rows,
  loan_total,scheduled_total,loan_paid,scheduled_paid
from rows
where abs(saved_arrears-schedule_arrears)>0.01
  or installment_rows<>term_weeks
  or abs(loan_total-scheduled_total)>0.01
  or abs(loan_paid-scheduled_paid)>0.01
order by abs(saved_arrears-schedule_arrears) desc,loan_no;
