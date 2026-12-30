-- Bripta only. Run once in Supabase SQL Editor after reviewing the preflight.
-- Keeps seven days of cron run details. Existing SMS and aging jobs are unchanged.
-- Older records are archived in a private schema before removal.
-- If any check fails, this whole transaction rolls back.
begin;

create schema if not exists bripta_log_archive_20261230;
revoke all on schema bripta_log_archive_20261230 from public, anon, authenticated;

create table if not exists bripta_log_archive_20261230.cron_run_batches (
  batch_no bigint primary key,
  row_count bigint not null check (row_count between 1 and 250),
  records jsonb not null,
  archived_at timestamptz not null default now()
);
revoke all on bripta_log_archive_20261230.cron_run_batches from public, anon, authenticated;

do $cleanup$
declare
  v_cutoff timestamptz := now() - interval '7 days';
  v_expected bigint;
  v_archived bigint;
  v_deleted bigint;
begin
  if not exists (
    select 1 from cron.job
    where jobname = 'bripta-auto-send-queued-repayment-sms'
      and active
      and command like '%nngscmpsxtqqjzcnsrbi.supabase.co%'
  ) then
    raise exception 'Bripta SMS job/project guard failed; stop without changing history';
  end if;
  if not has_table_privilege(current_user, 'cron.job_run_details', 'SELECT')
     or not has_table_privilege(current_user, 'cron.job_run_details', 'DELETE')
     or not has_table_privilege(current_user, 'cron.job_run_details', 'INSERT') then
    raise exception 'Cron SELECT, DELETE, and INSERT privileges are required for backed-up cleanup and rollback';
  end if;
  if exists (select 1 from bripta_log_archive_20261230.cron_run_batches) then
    raise exception 'Archive already contains records; do not rerun this migration';
  end if;
  if exists (select 1 from cron.job where jobname = 'bripta-retain-cron-history-7d') then
    raise exception 'Retention job already exists; do not overwrite it';
  end if;
  select count(*) into v_expected
  from cron.job_run_details
  where end_time < v_cutoff;

  with numbered as (
    select d.*, row_number() over (order by d.runid) as archive_row_number
    from cron.job_run_details d
    where d.end_time < v_cutoff
  ), batches as (
    select ((archive_row_number - 1) / 250)::bigint as batch_no,
           count(*)::bigint as row_count,
           jsonb_agg(to_jsonb(numbered) - 'archive_row_number' order by runid) as records
    from numbered
    group by 1
  )
  insert into bripta_log_archive_20261230.cron_run_batches (batch_no, row_count, records)
  select batch_no, row_count, records from batches;

  select coalesce(sum(row_count), 0) into v_archived
  from bripta_log_archive_20261230.cron_run_batches;
  if v_archived <> v_expected then
    raise exception 'Archive count % differs from old run count %', v_archived, v_expected;
  end if;

  delete from cron.job_run_details where end_time < v_cutoff;
  get diagnostics v_deleted = row_count;
  if v_deleted <> v_expected then
    raise exception 'Deleted count % differs from archived count %', v_deleted, v_expected;
  end if;
end
$cleanup$;

select cron.schedule(
  'bripta-retain-cron-history-7d',
  '17 0 * * *',
  $$delete from cron.job_run_details where end_time < now() - interval '7 days';$$
);

commit;

-- Share only these counts. Do not export the private archive's records or cron commands.
select (select coalesce(sum(row_count), 0) from bripta_log_archive_20261230.cron_run_batches) as archived_old_runs,
       (select count(*) from cron.job_run_details where end_time < now() - interval '7 days') as old_runs_remaining,
       (select count(*) from cron.job_run_details) as recent_runs_retained,
       (select count(*) from cron.job where jobname = 'bripta-retain-cron-history-7d' and active) as retention_jobs_active,
       round(pg_total_relation_size('bripta_log_archive_20261230.cron_run_batches'::regclass)::numeric / 1048576, 2) as private_archive_mib;
