-- Bripta Supabase SQL Editor: read-only database size audit.
-- This reads PostgreSQL size and statistics catalogs only. It changes nothing.
-- Row and dead-row counts are estimates; sizes are actual allocated bytes.

with relation_sizes as (
  select
    n.nspname as schema_name,
    c.relname as relation_name,
    pg_table_size(c.oid) as table_bytes,
    pg_indexes_size(c.oid) as index_bytes,
    pg_total_relation_size(c.oid) as total_bytes,
    greatest(c.reltuples, 0)::bigint as estimated_rows,
    coalesce(s.n_dead_tup, 0) as estimated_dead_rows,
    s.last_autovacuum,
    s.last_autoanalyze
  from pg_class c
  join pg_namespace n on n.oid = c.relnamespace
  left join pg_stat_all_tables s on s.relid = c.oid
  where c.relkind in ('r', 'm')
    and n.nspname not in ('pg_catalog', 'information_schema', 'pg_toast')
),
largest as (
  select *, row_number() over (order by total_bytes desc, schema_name, relation_name) as rank_no
  from relation_sizes
)
select
  'DATABASE TOTAL' as section,
  current_database()::text as schema_name,
  ''::text as relation_name,
  null::numeric as table_mib,
  null::numeric as index_mib,
  round(pg_database_size(current_database())::numeric / 1048576, 2) as total_mib,
  null::bigint as estimated_rows,
  null::bigint as estimated_dead_rows,
  null::timestamptz as last_autovacuum,
  null::timestamptz as last_autoanalyze
union all
select
  'SCHEMA TOTAL',
  schema_name,
  '',
  round(sum(table_bytes)::numeric / 1048576, 2),
  round(sum(index_bytes)::numeric / 1048576, 2),
  round(sum(total_bytes)::numeric / 1048576, 2),
  sum(estimated_rows),
  sum(estimated_dead_rows),
  null::timestamptz,
  null::timestamptz
from relation_sizes
group by schema_name
union all
select
  'LARGEST RELATION',
  schema_name,
  relation_name,
  round(table_bytes::numeric / 1048576, 2),
  round(index_bytes::numeric / 1048576, 2),
  round(total_bytes::numeric / 1048576, 2),
  estimated_rows,
  estimated_dead_rows,
  last_autovacuum,
  last_autoanalyze
from largest
where rank_no <= 25
order by section, total_mib desc nulls last, schema_name, relation_name;
