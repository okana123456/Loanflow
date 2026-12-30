-- Bripta Supabase SQL Editor: read-only pg_net and pg_cron history audit.
-- Does not show HTTP response content or cron commands, which may hold secrets.
-- Does not change jobs, payments, SMS, tables, or settings.

with http_history as (
  select count(*)::bigint as rows,
         count(*) filter (where created < now() - interval '6 hours')::bigint as older_than_6_hours,
         min(created) as oldest,
         max(created) as newest,
         count(*) filter (where status_code >= 400 or timed_out or error_msg is not null)::bigint as errors
  from net._http_response
),
cron_history as (
  select d.jobid,
         count(*)::bigint as rows,
         count(*) filter (where d.end_time < now() - interval '7 days')::bigint as older_than_7_days,
         min(d.start_time) as oldest,
         max(d.start_time) as newest,
         count(*) filter (where d.status <> 'succeeded')::bigint as errors
  from cron.job_run_details d
  group by d.jobid
)
select
  'HTTP RESPONSES' as section,
  'net._http_response'::text as item,
  h.rows,
  h.older_than_6_hours as old_rows,
  h.oldest,
  h.newest,
  h.errors,
  round(pg_total_relation_size('net._http_response'::regclass)::numeric / 1048576, 2) as relation_mib,
  current_setting('pg_net.ttl', true)::text as setting_or_schedule,
  null::boolean as job_active
from http_history h
union all
select
  'CRON JOB',
  coalesce(j.jobname, '[unscheduled job ' || coalesce(j.jobid, h.jobid)::text || ']'),
  coalesce(h.rows, 0),
  coalesce(h.older_than_7_days, 0),
  h.oldest,
  h.newest,
  coalesce(h.errors, 0),
  null::numeric,
  j.schedule,
  j.active
from cron.job j
full join cron_history h on h.jobid = j.jobid
union all
select
  'CRON HISTORY TOTAL',
  'cron.job_run_details',
  count(*)::bigint,
  count(*) filter (where end_time < now() - interval '7 days')::bigint,
  min(start_time),
  max(start_time),
  count(*) filter (where status <> 'succeeded')::bigint,
  round(pg_total_relation_size('cron.job_run_details'::regclass)::numeric / 1048576, 2),
  null::text,
  null::boolean
from cron.job_run_details
order by section, rows desc, item;
