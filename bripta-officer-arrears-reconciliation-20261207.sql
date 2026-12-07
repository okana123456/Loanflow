-- READ ONLY. Run in BRIPTA's Supabase SQL Editor, not Nyilora.
-- Compare the saved arrears, overdue installments and NPL split by branch/officer.
-- No client names, ID numbers, phone numbers or receipt codes are returned.
with params as (
  select (now() at time zone 'Africa/Nairobi')::date as today_ke
), overdue_installments as (
  select s.loan_id,
    count(*) filter (where s.due_date<p.today_ke and s.total_due-s.total_paid>0.01) as missed_installments,
    coalesce(sum(greatest(0,s.total_due-s.total_paid)) filter
      (where s.due_date<p.today_ke),0)::numeric(16,2) as unpaid_past_due,
    min(s.due_date) filter
      (where s.due_date<p.today_ke and s.total_due-s.total_paid>0.01) as oldest_unpaid_due,
    count(*) as schedule_rows,
    coalesce(sum(s.total_due),0)::numeric(16,2) as scheduled_total,
    coalesce(sum(s.total_paid),0)::numeric(16,2) as scheduled_paid
  from public.loan_schedules s cross join params p
  group by s.loan_id
), loan_facts as (
  select coalesce(b.name,'UNASSIGNED BRANCH') as branch,
    st.id as officer_id,
    coalesce(st.name,'UNASSIGNED OFFICER') as officer,
    case when st.id is null then 'unassigned'
      when st.is_active is false then 'inactive staff'
      when st.role not ilike '%loan_officer%' then 'not loan officer'
      when st.role ilike '%admin%' or st.role ilike '%branch_manager%' then 'management role'
      else 'officer report' end as officer_visibility,
    l.id,l.client_id,l.outstanding_balance,
    least(greatest(l.outstanding_balance,0),greatest(coalesce(l.arrears_amount,0),0))::numeric(16,2) as saved_arrears,
    least(greatest(l.outstanding_balance,0),coalesce(i.unpaid_past_due,0))::numeric(16,2) as schedule_arrears,
    coalesce(l.overdue_days,0) as saved_overdue_days,
    case when i.oldest_unpaid_due is null then 0
      else p.today_ke-i.oldest_unpaid_due end as schedule_overdue_days,
    coalesce(i.missed_installments,0) as missed_installments,
    case when i.schedule_rows is null or
      abs(i.scheduled_total-l.total_payable)>0.01 or
      abs(i.scheduled_paid-l.total_paid)>0.01 then 1 else 0 end as schedule_needs_review
  from public.loans l
  cross join params p
  left join public.bripta_branches b on b.id=l.branch_id and b.business_id=l.business_id
  left join public.loan_staff st on st.id=l.loan_officer_id and st.business_id=l.business_id
  left join overdue_installments i on i.loan_id=l.id
  where l.business_id='BIZ-B3F5E5D9'
    and l.status='active' and l.outstanding_balance>0.01
), grouped as (
  select case when grouping(branch)=1 then 'BUSINESS TOTAL'
      when grouping(officer)=1 then 'BRANCH TOTAL' else 'OFFICER' end as section,
    case when grouping(branch)=1 then 'ALL BRANCHES' else branch end as branch,
    case when grouping(officer)=1 then 'ALL OFFICERS' else officer end as officer,
    case when grouping(officer)=1 then 'includes all staff and unassigned loans'
      else officer_visibility end as officer_visibility,
    count(*) as active_loans,count(distinct client_id) as active_clients,
    sum(outstanding_balance)::numeric(16,2) as outstanding_kes,
    sum(saved_arrears) filter (where saved_overdue_days<180)::numeric(16,2) as saved_regular_arrears_kes,
    sum(saved_arrears) filter (where saved_overdue_days>=180)::numeric(16,2) as saved_npl_arrears_kes,
    sum(saved_arrears)::numeric(16,2) as saved_total_arrears_kes,
    sum(schedule_arrears)::numeric(16,2) as overdue_installment_total_kes,
    sum(schedule_arrears) filter (where schedule_overdue_days>=180)::numeric(16,2) as overdue_installment_npl_kes,
    sum(missed_installments) as missed_installments,
    sum(schedule_needs_review) as loans_with_schedule_mismatch
  from loan_facts
  group by grouping sets ((branch,officer_id,officer,officer_visibility),(branch),())
)
select section,branch,officer,officer_visibility,active_loans,active_clients,
  outstanding_kes,coalesce(saved_regular_arrears_kes,0) as saved_regular_arrears_kes,
  coalesce(saved_npl_arrears_kes,0) as saved_npl_arrears_kes,
  saved_total_arrears_kes,overdue_installment_total_kes,
  coalesce(overdue_installment_npl_kes,0) as overdue_installment_npl_kes,
  missed_installments,loans_with_schedule_mismatch
from grouped
order by case section when 'BRANCH TOTAL' then 0 when 'OFFICER' then 1 else 2 end,
  branch,officer;
