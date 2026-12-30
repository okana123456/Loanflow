-- Run in Bripta's Supabase SQL Editor only. This does not change data.
-- Do not paste cron commands or HTTP response bodies into a chat: they may contain secrets.
select current_database() as database_name,
       current_user as sql_role,
       has_table_privilege(current_user, 'cron.job_run_details', 'SELECT') as cron_select,
       has_table_privilege(current_user, 'cron.job_run_details', 'INSERT') as cron_restore_possible,
       has_table_privilege(current_user, 'cron.job_run_details', 'DELETE') as cron_delete,
       exists (select 1 from cron.job where jobname = 'bripta-auto-send-queued-repayment-sms' and active and command like '%nngscmpsxtqqjzcnsrbi.supabase.co%') as bripta_project_check,
       pg_get_userbyid(c.relowner) as cron_table_owner,
       (select count(*) from cron.job_run_details where end_time < now() - interval '7 days') as cron_old_ended_rows,
       (select count(*) from cron.job_run_details where status <> 'succeeded' and end_time < now() - interval '7 days') as cron_old_failed_rows,
       (select count(*) from net._http_response) as current_http_rows,
       round(pg_total_relation_size('net._http_response'::regclass)::numeric / 1048576, 2) as http_relation_mib,
       round(pg_total_relation_size('cron.job_run_details'::regclass)::numeric / 1048576, 2) as cron_relation_mib
from pg_class c
where c.oid = 'cron.job_run_details'::regclass;
