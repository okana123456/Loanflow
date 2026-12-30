-- Bripta only. Run each VACUUM statement separately in Supabase SQL Editor,
-- after the retention migration has succeeded, during a quiet period.
-- VACUUM FULL cannot run inside BEGIN/COMMIT and briefly locks its own table.
-- The HTTP table still has current responses; do not truncate it.
-- If a statement says permission denied or transaction block, stop and report it.

vacuum (full, analyze) net._http_response;

vacuum (full, analyze) cron.job_run_details;

-- After both commands, run this read-only check separately.
select round(pg_database_size(current_database())::numeric / 1048576, 2) as database_mib,
       round(pg_total_relation_size('net._http_response'::regclass)::numeric / 1048576, 2) as http_response_mib,
       round(pg_total_relation_size('cron.job_run_details'::regclass)::numeric / 1048576, 2) as cron_history_mib,
       (select count(*) from net._http_response) as current_http_responses,
       (select count(*) from cron.job_run_details) as recent_cron_runs,
       (select count(*) from cron.job where jobname = 'bripta-auto-send-queued-repayment-sms' and active) as existing_sms_jobs_active,
       (select count(*) from cron.job where jobname = 'bripta-retain-cron-history-7d' and active) as retention_jobs_active;
