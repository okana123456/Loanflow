-- Run once in Bripta's Supabase SQL Editor. Existing rows are not rewritten.
-- A person's National ID may occur only once per business, whether that
-- person is entered as a borrower or as a guarantor.
begin;
alter table public.loan_clients
  add column if not exists next_of_kin_id_number text;

create index if not exists loan_clients_business_normalized_id_idx
  on public.loan_clients (business_id, (nullif(regexp_replace(upper(coalesce(id_number, '')), '[^A-Z0-9]', '', 'g'), '')));
create index if not exists loan_clients_business_normalized_guarantor_id_idx
  on public.loan_clients (business_id, (nullif(regexp_replace(upper(coalesce(next_of_kin_id_number, '')), '[^A-Z0-9]', '', 'g'), '')));

create or replace function public.bripta_block_duplicate_person_ids()
returns trigger
language plpgsql
security definer
set search_path = ''
as $$
declare
  v_client_id text;
  v_guarantor_id text;
  v_check_client boolean;
  v_check_guarantor boolean;
begin
  if new.business_id is null then
    return new;
  end if;

  if tg_op = 'INSERT' then
    v_check_client := true;
    v_check_guarantor := true;
  else
    v_check_client := new.business_id is distinct from old.business_id
      or new.id_number is distinct from old.id_number;
    v_check_guarantor := new.business_id is distinct from old.business_id
      or new.next_of_kin_id_number is distinct from old.next_of_kin_id_number;
    if not v_check_client and not v_check_guarantor then
      return new;
    end if;
  end if;

  v_client_id := nullif(pg_catalog.regexp_replace(pg_catalog.upper(coalesce(new.id_number, '')), '[^A-Z0-9]', '', 'g'), '');
  v_guarantor_id := nullif(pg_catalog.regexp_replace(pg_catalog.upper(coalesce(new.next_of_kin_id_number, '')), '[^A-Z0-9]', '', 'g'), '');

  if v_client_id is not null and v_client_id = v_guarantor_id then
    raise exception using errcode = '23505', message = 'Client and guarantor cannot have the same National ID';
  end if;

  -- Serialize checks for this business so concurrent registrations cannot
  -- both pass before either row becomes visible.
  perform pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtext(new.business_id), 20261202);

  if v_check_client and v_client_id is not null and exists (
    select 1 from public.loan_clients c
    where c.business_id = new.business_id and c.id is distinct from new.id
      and (
        nullif(pg_catalog.regexp_replace(pg_catalog.upper(coalesce(c.id_number, '')), '[^A-Z0-9]', '', 'g'), '') = v_client_id
        or nullif(pg_catalog.regexp_replace(pg_catalog.upper(coalesce(c.next_of_kin_id_number, '')), '[^A-Z0-9]', '', 'g'), '') = v_client_id
      )
  ) then
    raise exception using errcode = '23505', message = 'This National ID is already registered as a client or guarantor';
  end if;

  if v_check_guarantor and v_guarantor_id is not null and exists (
    select 1 from public.loan_clients c
    where c.business_id = new.business_id and c.id is distinct from new.id
      and (
        nullif(pg_catalog.regexp_replace(pg_catalog.upper(coalesce(c.id_number, '')), '[^A-Z0-9]', '', 'g'), '') = v_guarantor_id
        or nullif(pg_catalog.regexp_replace(pg_catalog.upper(coalesce(c.next_of_kin_id_number, '')), '[^A-Z0-9]', '', 'g'), '') = v_guarantor_id
      )
  ) then
    raise exception using errcode = '23505', message = 'This National ID is already registered as a client or guarantor';
  end if;

  return new;
end;
$$;

revoke all on function public.bripta_block_duplicate_person_ids() from public, anon, authenticated;
drop trigger if exists trg_bripta_block_duplicate_person_ids on public.loan_clients;
create trigger trg_bripta_block_duplicate_person_ids
before insert or update of business_id, id_number, next_of_kin_id_number
on public.loan_clients
for each row execute function public.bripta_block_duplicate_person_ids();
commit;

-- Read-only verification of the migration.
select
  exists (select 1 from information_schema.columns where table_schema='public' and table_name='loan_clients' and column_name='next_of_kin_id_number') as guarantor_id_column_present,
  exists (select 1 from pg_trigger where tgname='trg_bripta_block_duplicate_person_ids' and not tgisinternal) as duplicate_guard_present;
