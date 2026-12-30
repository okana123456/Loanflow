-- Bripta only. Reverses the retention job and restores initially archived cron runs.
-- Run only if the migration completed. Later daily deletions are not in this archive.
begin;

do $rollback$
declare
  v_batch_rows bigint;
  v_restored bigint;
  v_jobid bigint;
begin
  if not has_table_privilege(current_user, 'cron.job_run_details', 'INSERT') then
    raise exception 'Cron INSERT privilege is needed to restore archived run details';
  end if;
  select coalesce(sum(row_count), 0) into v_batch_rows
  from bripta_log_archive_20261230.cron_run_batches;
  if v_batch_rows = 0 then
    raise exception 'No original archive found; nothing restored';
  end if;
  select jobid into v_jobid
  from cron.job
  where jobname = 'bripta-retain-cron-history-7d';
  if v_jobid is null then
    raise exception 'Retention job missing; review before rollback';
  end if;
  perform cron.unschedule(v_jobid);

  insert into cron.job_run_details
  select r.*
  from bripta_log_archive_20261230.cron_run_batches a
  cross join lateral jsonb_populate_recordset(null::cron.job_run_details, a.records) r
  where not exists (
    select 1 from cron.job_run_details current_run where current_run.runid = r.runid
  );
  get diagnostics v_restored = row_count;
  if (select count(*)
      from bripta_log_archive_20261230.cron_run_batches a
      cross join lateral jsonb_populate_recordset(null::cron.job_run_details, a.records) r
      where not exists (select 1 from cron.job_run_details d where d.runid = r.runid)) <> 0 then
    raise exception 'Some archived runs could not be restored';
  end if;
  raise notice 'Restored % old cron run details from % archived rows', v_restored, v_batch_rows;
end
$rollback$;

commit;

select (select count(*) from cron.job where jobname = 'bripta-retain-cron-history-7d') as retention_jobs_remaining,
       (select coalesce(sum(row_count), 0) from bripta_log_archive_20261230.cron_run_batches) as archived_rows_preserved;
