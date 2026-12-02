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


-- Run once in Bripta's Supabase SQL Editor before deploying the code changes.
-- Does not alter existing loan balances or resend SMS.
begin;
alter table public.loan_repayments add column if not exists sms_balance_after numeric(14,2);
alter table public.bripta_sms_wallets add column if not exists balance_guard_activated_at timestamptz not null default now();

-- Only the staff member who recorded this repayment (or the callback's
-- service role) can finalize its SMS balance. The value must match the loan
-- balance already saved in the database.
create or replace function public.bripta_finalize_repayment_sms_balance(
  p_repayment_id uuid, p_balance numeric
) returns void
language plpgsql
security definer
set search_path = ''
as $$
declare
  v_repayment public.loan_repayments%rowtype;
  v_loan public.loans%rowtype;
begin
  if p_balance is null or p_balance < 0 then
    raise exception 'Invalid post-payment balance';
  end if;

  select * into v_repayment from public.loan_repayments
  where id = p_repayment_id for update;
  if v_repayment.id is null then
    raise exception 'Repayment not found';
  end if;
  if pg_catalog.current_setting('request.jwt.claim.role', true) is distinct from 'service_role'
     and not exists (
       select 1 from public.loan_staff s
       where s.id = v_repayment.collected_by
         and s.business_id = v_repayment.business_id
         and s.is_active = true
         and (s.auth_user_id = auth.uid()
           or (s.auth_user_id is null and pg_catalog.lower(s.email) = pg_catalog.lower(auth.jwt()->>'email')))
     ) then
    raise exception 'Not authorized to finalize this repayment';
  end if;

  select * into v_loan from public.loans where id = v_repayment.loan_id;
  if v_loan.id is null or v_loan.business_id <> v_repayment.business_id
     or pg_catalog.round(v_loan.outstanding_balance::numeric, 2) <> pg_catalog.round(p_balance, 2) then
    raise exception 'Saved loan balance does not match this repayment';
  end if;
  if exists (
    select 1 from public.loan_repayments later
    where later.loan_id = v_repayment.loan_id
      and later.created_at > v_repayment.created_at
  ) then
    raise exception 'A later repayment exists; review this SMS balance manually';
  end if;
  if v_repayment.sms_balance_after is not null
     and pg_catalog.round(v_repayment.sms_balance_after, 2) <> pg_catalog.round(p_balance, 2) then
    raise exception 'Repayment SMS balance was already finalized differently';
  end if;

  update public.loan_repayments
  set sms_balance_after = pg_catalog.round(p_balance, 2)
  where id = p_repayment_id and sms_balance_after is null;
end;
$$;

revoke all on function public.bripta_finalize_repayment_sms_balance(uuid,numeric) from public,anon;
grant execute on function public.bripta_finalize_repayment_sms_balance(uuid,numeric) to authenticated,service_role;

create or replace function public.bripta_claim_repayment_sms(p_repayment_id uuid)
returns jsonb
language plpgsql
security definer
set search_path=public
as $$
declare
  v_outbox public.bripta_sms_outbox%rowtype;
  v_wallet public.bripta_sms_wallets%rowtype;
  v_repayment public.loan_repayments%rowtype;
  v_loan public.loans%rowtype;
  v_client public.loan_clients%rowtype;
  v_first_name text;
  v_amount_text text;
  v_balance_text text;
  v_message text;
  v_segments integer;
begin
  select * into v_outbox from public.bripta_sms_outbox
  where repayment_id=p_repayment_id for update;
  if v_outbox.id is null then
    return jsonb_build_object('ok',false,'code','not_queued');
  end if;
  if v_outbox.status='sent' then
    return jsonb_build_object('ok',true,'already_sent',true,'outbox_id',v_outbox.id);
  end if;
  if v_outbox.status in ('sending','delivery_unknown') then
    return jsonb_build_object('ok',false,'code',v_outbox.status,'outbox_id',v_outbox.id);
  end if;

  select * into v_wallet from public.bripta_sms_wallets
  where business_id=v_outbox.business_id for update;
  if v_wallet.business_id is null or not v_wallet.enabled then
    return jsonb_build_object('ok',false,'code','sms_disabled');
  end if;

  select * into v_repayment from public.loan_repayments where id=p_repayment_id;
  select * into v_loan from public.loans where id=v_outbox.loan_id;
  select * into v_client from public.loan_clients where id=v_outbox.client_id;
  if v_repayment.id is null or v_loan.id is null or v_client.id is null then
    update public.bripta_sms_outbox set status='failed',last_error='Linked repayment, loan or client is missing',updated_at=now()
    where id=v_outbox.id;
    return jsonb_build_object('ok',false,'code','missing_link');
  end if;
  if nullif(regexp_replace(coalesce(v_client.phone,''),'[^0-9]','','g'),'') is null then
    update public.bripta_sms_outbox set status='failed',last_error='Client phone number is missing',updated_at=now()
    where id=v_outbox.id;
    return jsonb_build_object('ok',false,'code','missing_phone');
  end if;

  -- A repayment is inserted before the loan update. Do not send its SMS
  -- until the writer has saved the balance immediately after that payment.
  -- Older queued messages predate this guard and retain their old behavior.
  if v_outbox.business_id='BIZ-B3F5E5D9'
     and coalesce(v_repayment.loan_portion,0)>0
     and v_repayment.created_at>=v_wallet.balance_guard_activated_at
     and v_repayment.sms_balance_after is null then
    return jsonb_build_object('ok',false,'code','balance_pending','outbox_id',v_outbox.id);
  end if;

  v_first_name=split_part(trim(coalesce(v_client.full_name,'Client')),' ',1);
  v_amount_text=case
    when round(v_repayment.amount,2)=trunc(v_repayment.amount) then to_char(v_repayment.amount,'FM999G999G999G990')
    else to_char(v_repayment.amount,'FM999G999G999G990D00') end;
  v_balance_text=case
    when round(greatest(0,coalesce(v_repayment.sms_balance_after,v_loan.outstanding_balance,0)),2)=trunc(greatest(0,coalesce(v_repayment.sms_balance_after,v_loan.outstanding_balance,0)))
      then to_char(greatest(0,coalesce(v_repayment.sms_balance_after,v_loan.outstanding_balance,0)),'FM999G999G999G990')
    else to_char(greatest(0,coalesce(v_repayment.sms_balance_after,v_loan.outstanding_balance,0)),'FM999G999G999G990D00') end;
  v_message='Thank you '||v_first_name||', we received your KES '||v_amount_text||'. Your Bripta Enterprises balance is KES '||v_balance_text||'.';
  v_segments=case when char_length(v_message)<=160 then 1 else ceil(char_length(v_message)/153.0)::integer end;

  if v_wallet.credits_purchased-v_wallet.credits_used < v_segments then
    update public.bripta_sms_outbox
      set status='blocked_no_credit',message=v_message,segments=v_segments,
          recipient=v_client.phone,last_error='SMS credits are insufficient',updated_at=now()
    where id=v_outbox.id;
    return jsonb_build_object('ok',false,'code','insufficient_credits',
      'remaining',greatest(0,v_wallet.credits_purchased-v_wallet.credits_used));
  end if;

  update public.bripta_sms_wallets
    set credits_used=credits_used+v_segments,updated_at=now()
  where business_id=v_wallet.business_id;
  update public.bripta_sms_outbox
    set status='sending',recipient=v_client.phone,message=v_message,segments=v_segments,
        credits_reserved=v_segments,attempts=attempts+1,last_error=null,updated_at=now()
  where id=v_outbox.id;

  return jsonb_build_object('ok',true,'outbox_id',v_outbox.id,'business_id',v_outbox.business_id,
    'recipient',v_client.phone,'message',v_message,'segments',v_segments,'sender_id',v_wallet.sender_id);
end;
$$;

revoke all on function public.bripta_claim_repayment_sms(uuid) from public, anon, authenticated;
grant execute on function public.bripta_claim_repayment_sms(uuid) to service_role;
commit;

select
  exists (select 1 from information_schema.columns where table_schema='public' and table_name='loan_repayments' and column_name='sms_balance_after') as sms_balance_column_present,
  exists (select 1 from information_schema.columns where table_schema='public' and table_name='bripta_sms_wallets' and column_name='balance_guard_activated_at') as sms_guard_column_present,
  to_regprocedure('public.bripta_finalize_repayment_sms_balance(uuid,numeric)') is not null as sms_finalize_function_present,
  (select balance_guard_activated_at from public.bripta_sms_wallets where business_id='BIZ-B3F5E5D9') as sms_guard_activated_at;
