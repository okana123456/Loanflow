-- Bripta / TalkSasa transactional SMS wallet.
--
-- Bripta sees only the SMS credits sold to the business. TalkSasa wholesale
-- costs, API credentials and provider balance are never stored here.
-- This setup does not modify repayments, loans, schedules or balances.

begin;

create extension if not exists pgcrypto;

alter table public.loan_repayments
  add column if not exists sms_balance_after numeric(14,2);

create table if not exists public.bripta_sms_wallets (
  business_id text primary key,
  credits_purchased bigint not null default 0 check (credits_purchased >= 0),
  credits_used bigint not null default 0 check (credits_used >= 0),
  low_balance_threshold integer not null default 100 check (low_balance_threshold >= 0),
  sender_id text not null default 'BRIPTA',
  enabled boolean not null default true,
  balance_guard_activated_at timestamptz not null default now(),
  activated_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
alter table public.bripta_sms_wallets
  add column if not exists balance_guard_activated_at timestamptz not null default now();

create table if not exists public.bripta_sms_topups (
  id uuid primary key default gen_random_uuid(),
  business_id text not null references public.bripta_sms_wallets(business_id) on delete cascade,
  credits integer not null check (credits > 0),
  customer_amount_paid numeric(14,2),
  customer_reference text,
  note text,
  created_at timestamptz not null default now()
);

create table if not exists public.bripta_sms_outbox (
  id uuid primary key default gen_random_uuid(),
  business_id text not null,
  repayment_id uuid unique references public.loan_repayments(id) on delete set null,
  loan_id uuid references public.loans(id) on delete set null,
  client_id uuid references public.loan_clients(id) on delete set null,
  client_name text,
  recipient text,
  message text,
  message_type text not null default 'repayment'
    check (message_type in ('repayment','onboarding','test')),
  segments integer not null default 0 check (segments >= 0),
  credits_reserved integer not null default 0 check (credits_reserved >= 0),
  status text not null default 'queued'
    check (status in ('queued','sending','sent','failed','delivery_unknown','blocked_no_credit')),
  provider_uid text,
  provider_response jsonb,
  attempts integer not null default 0,
  last_error text,
  queued_at timestamptz not null default now(),
  sent_at timestamptz,
  updated_at timestamptz not null default now()
);

create index if not exists bripta_sms_outbox_business_status_idx
  on public.bripta_sms_outbox(business_id,status,queued_at desc);
create index if not exists bripta_sms_outbox_repayment_idx
  on public.bripta_sms_outbox(repayment_id);
create index if not exists bripta_sms_topups_business_date_idx
  on public.bripta_sms_topups(business_id,created_at desc);

-- Bripta's live business wallet starts at zero. Credits are added privately
-- only after a bundle is paid for (or when you grant test credits).
insert into public.bripta_sms_wallets(business_id,sender_id)
values('BIZ-B3F5E5D9','BRIPTA')
on conflict (business_id) do update set sender_id='BRIPTA',updated_at=now();

alter table public.bripta_sms_wallets enable row level security;
alter table public.bripta_sms_topups enable row level security;
alter table public.bripta_sms_outbox enable row level security;

drop policy if exists bripta_sms_wallet_read on public.bripta_sms_wallets;
create policy bripta_sms_wallet_read on public.bripta_sms_wallets
for select to authenticated using (exists (
  select 1 from public.loan_staff s
  where (s.auth_user_id=auth.uid() or lower(coalesce(s.email,''))=lower(coalesce(auth.jwt()->>'email','')))
    and s.business_id=bripta_sms_wallets.business_id
    and s.is_active=true
));

drop policy if exists bripta_sms_topups_read on public.bripta_sms_topups;
create policy bripta_sms_topups_read on public.bripta_sms_topups
for select to authenticated using (exists (
  select 1 from public.loan_staff s
  where (s.auth_user_id=auth.uid() or lower(coalesce(s.email,''))=lower(coalesce(auth.jwt()->>'email','')))
    and s.business_id=bripta_sms_topups.business_id
    and s.is_active=true
));

drop policy if exists bripta_sms_outbox_read on public.bripta_sms_outbox;
create policy bripta_sms_outbox_read on public.bripta_sms_outbox
for select to authenticated using (exists (
  select 1 from public.loan_staff s
  where (s.auth_user_id=auth.uid() or lower(coalesce(s.email,''))=lower(coalesce(auth.jwt()->>'email','')))
    and s.business_id=bripta_sms_outbox.business_id
    and s.is_active=true
));

grant select on public.bripta_sms_wallets,public.bripta_sms_topups,public.bripta_sms_outbox to authenticated;
grant all on public.bripta_sms_wallets,public.bripta_sms_topups,public.bripta_sms_outbox to service_role;

-- Every future repayment receives one outbox record. Historical imports and
-- payments dated before SMS activation are deliberately excluded.
create or replace function public.bripta_queue_repayment_sms()
returns trigger
language plpgsql
security definer
set search_path=public
as $$
declare
  v_activated_at timestamptz;
begin
  if coalesce(new.amount,0)<=0 or new.loan_id is null or new.business_id is null then
    return new;
  end if;
  if upper(coalesce(new.payment_reference,''))='IMPORT'
     or coalesce(new.receipt_no,'') like '%-IMP-%'
     or lower(coalesce(new.payment_method,''))='client_excess'
     or upper(coalesce(new.payment_reference,'')) like 'EXCESS-%'
     or lower(coalesce(new.notes,'')) like '%imported from excel%' then
    return new;
  end if;

  insert into public.bripta_sms_wallets(business_id)
  values(new.business_id)
  on conflict (business_id) do nothing;

  select activated_at into v_activated_at
  from public.bripta_sms_wallets where business_id=new.business_id;
  if coalesce(new.payment_date,new.created_at,now()) < v_activated_at then
    return new;
  end if;

  insert into public.bripta_sms_outbox(business_id,repayment_id,loan_id,client_id,client_name,message_type)
  select new.business_id,new.id,l.id,c.id,c.full_name,'repayment'
  from public.loans l
  join public.loan_clients c on c.id=l.client_id and c.business_id=l.business_id
  where l.id=new.loan_id and l.business_id=new.business_id
  on conflict (repayment_id) do nothing;

  return new;
end;
$$;

drop trigger if exists trg_bripta_queue_repayment_sms on public.loan_repayments;
create trigger trg_bripta_queue_repayment_sms
after insert on public.loan_repayments
for each row execute function public.bripta_queue_repayment_sms();

-- Atomically reserves SMS credits and returns the final, post-payment loan
-- balance. Only the Edge Function service role may execute this function.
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

create or replace function public.bripta_complete_repayment_sms(
  p_outbox_id uuid,
  p_status text,
  p_provider_uid text default null,
  p_provider_response jsonb default null,
  p_error text default null,
  p_refund boolean default false
) returns jsonb
language plpgsql
security definer
set search_path=public
as $$
declare v_outbox public.bripta_sms_outbox%rowtype;
begin
  if p_status not in ('sent','failed','delivery_unknown') then raise exception 'Invalid SMS completion status'; end if;
  select * into v_outbox from public.bripta_sms_outbox where id=p_outbox_id for update;
  if v_outbox.id is null then return jsonb_build_object('ok',false,'code','not_found'); end if;
  if v_outbox.status='sent' then return jsonb_build_object('ok',true,'already_sent',true); end if;

  if p_refund and v_outbox.credits_reserved>0 then
    update public.bripta_sms_wallets
      set credits_used=greatest(0,credits_used-v_outbox.credits_reserved),updated_at=now()
    where business_id=v_outbox.business_id;
  end if;
  update public.bripta_sms_outbox
    set status=p_status,provider_uid=p_provider_uid,provider_response=p_provider_response,
        last_error=p_error,sent_at=case when p_status='sent' then now() else null end,
        credits_reserved=case when p_refund then 0 else credits_reserved end,updated_at=now()
  where id=p_outbox_id;
  return jsonb_build_object('ok',true,'status',p_status);
end;
$$;

-- Service-only delivery check. Test messages use the same wallet and outbox
-- audit as repayment SMS without creating a repayment or changing a loan.
create or replace function public.bripta_claim_test_sms(
  p_business_id text,
  p_phone text
) returns jsonb
language plpgsql
security definer
set search_path=public
as $$
declare
  v_wallet public.bripta_sms_wallets%rowtype;
  v_outbox public.bripta_sms_outbox%rowtype;
  v_phone text;
  v_message constant text := 'Bripta Enterprises SMS test successful. Repayment notifications are now active.';
begin
  v_phone := regexp_replace(coalesce(p_phone,''),'[^0-9]','','g');
  if v_phone like '0%' then v_phone := '254'||substr(v_phone,2); end if;
  if length(v_phone)=9 then v_phone := '254'||v_phone; end if;
  if v_phone !~ '^254[17][0-9]{8}$' then
    return jsonb_build_object('ok',false,'code','invalid_phone');
  end if;

  select * into v_wallet from public.bripta_sms_wallets
  where business_id=p_business_id for update;
  if v_wallet.business_id is null or not v_wallet.enabled then
    return jsonb_build_object('ok',false,'code','sms_disabled');
  end if;

  select * into v_outbox from public.bripta_sms_outbox
  where business_id=p_business_id and client_name='System test'
    and regexp_replace(coalesce(recipient,''),'[^0-9]','','g')=v_phone
    and queued_at >= now()-interval '5 minutes'
    and status in ('sending','sent','delivery_unknown')
  order by queued_at desc limit 1;
  if v_outbox.id is not null then
    return jsonb_build_object('ok',true,'already_sent',true,'outbox_id',v_outbox.id,
      'status',v_outbox.status,'recipient',v_phone);
  end if;

  if v_wallet.credits_purchased-v_wallet.credits_used < 1 then
    return jsonb_build_object('ok',false,'code','insufficient_credits','remaining',0);
  end if;
  update public.bripta_sms_wallets set credits_used=credits_used+1,updated_at=now()
  where business_id=p_business_id;
  insert into public.bripta_sms_outbox(
    business_id,client_name,recipient,message,message_type,segments,credits_reserved,status,attempts
  ) values (p_business_id,'System test',v_phone,v_message,'test',1,1,'sending',1)
  returning * into v_outbox;

  return jsonb_build_object('ok',true,'outbox_id',v_outbox.id,'business_id',p_business_id,
    'recipient',v_phone,'message',v_message,'segments',1,'sender_id',v_wallet.sender_id);
end;
$$;

create unique index if not exists bripta_sms_outbox_one_onboarding_per_client_uidx
  on public.bripta_sms_outbox(client_id)
  where message_type = 'onboarding';

create or replace function public.bripta_queue_client_onboarding_sms()
returns trigger
language plpgsql
security definer
set search_path=public
as $$
declare
  v_first_name text;
  v_message text;
  v_segments integer;
begin
  if new.business_id is null then
    return new;
  end if;
  if lower(coalesce(new.notes,'')) like '%imported from excel%' then
    return new;
  end if;
  if nullif(regexp_replace(coalesce(new.phone,''),'[^0-9]','','g'),'') is null then
    return new;
  end if;

  insert into public.bripta_sms_wallets(business_id)
  values(new.business_id)
  on conflict (business_id) do nothing;

  v_first_name := split_part(trim(coalesce(new.full_name,'Client')),' ',1);
  v_message := 'Welcome '||v_first_name||' to Bripta Enterprises. Your client account is active. Keep your receipts safely and contact Bripta for any support.';
  v_segments := case when char_length(v_message)<=160 then 1 else ceil(char_length(v_message)/153.0)::integer end;

  insert into public.bripta_sms_outbox(
    business_id,client_id,client_name,recipient,message,message_type,segments,status
  ) values (
    new.business_id,new.id,new.full_name,new.phone,v_message,'onboarding',v_segments,'queued'
  )
  on conflict do nothing;

  return new;
end;
$$;

drop trigger if exists trg_bripta_queue_client_onboarding_sms on public.loan_clients;
create trigger trg_bripta_queue_client_onboarding_sms
after insert on public.loan_clients
for each row execute function public.bripta_queue_client_onboarding_sms();

create or replace function public.bripta_claim_client_onboarding_sms(p_client_id uuid)
returns jsonb
language plpgsql
security definer
set search_path=public
as $$
declare
  v_outbox public.bripta_sms_outbox%rowtype;
  v_wallet public.bripta_sms_wallets%rowtype;
begin
  select * into v_outbox
  from public.bripta_sms_outbox
  where client_id=p_client_id and message_type='onboarding'
  order by queued_at desc
  limit 1
  for update;

  if v_outbox.id is null then return jsonb_build_object('ok',false,'code','not_queued'); end if;
  if v_outbox.status='sent' then return jsonb_build_object('ok',true,'already_sent',true,'outbox_id',v_outbox.id); end if;
  if v_outbox.status in ('sending','delivery_unknown') then return jsonb_build_object('ok',false,'code',v_outbox.status,'outbox_id',v_outbox.id); end if;

  select * into v_wallet from public.bripta_sms_wallets
  where business_id=v_outbox.business_id for update;
  if v_wallet.business_id is null or not v_wallet.enabled then
    return jsonb_build_object('ok',false,'code','sms_disabled');
  end if;
  if v_wallet.credits_purchased-v_wallet.credits_used < greatest(1,v_outbox.segments) then
    update public.bripta_sms_outbox
      set status='blocked_no_credit',last_error='SMS credits are insufficient',updated_at=now()
    where id=v_outbox.id;
    return jsonb_build_object('ok',false,'code','insufficient_credits',
      'remaining',greatest(0,v_wallet.credits_purchased-v_wallet.credits_used));
  end if;

  update public.bripta_sms_wallets
    set credits_used=credits_used+greatest(1,v_outbox.segments),updated_at=now()
  where business_id=v_wallet.business_id;
  update public.bripta_sms_outbox
    set status='sending',credits_reserved=greatest(1,v_outbox.segments),
        attempts=attempts+1,last_error=null,updated_at=now()
  where id=v_outbox.id
  returning * into v_outbox;

  return jsonb_build_object('ok',true,'outbox_id',v_outbox.id,'business_id',v_outbox.business_id,
    'recipient',v_outbox.recipient,'message',v_outbox.message,
    'segments',greatest(1,v_outbox.segments),'sender_id',v_wallet.sender_id);
end;
$$;

-- Private bundle allocation function. Run this only from the Supabase SQL
-- editor after Bripta pays you. It stores Bripta's retail payment only.
create or replace function public.bripta_owner_add_sms_credits(
  p_business_id text,
  p_credits integer,
  p_customer_amount_paid numeric default null,
  p_customer_reference text default null,
  p_note text default null
) returns jsonb
language plpgsql
security definer
set search_path=public
as $$
declare v_remaining bigint;
begin
  if coalesce(p_credits,0)<=0 then raise exception 'Credits must be greater than zero'; end if;
  insert into public.bripta_sms_wallets(business_id,credits_purchased)
  values(p_business_id,p_credits)
  on conflict (business_id) do update
    set credits_purchased=bripta_sms_wallets.credits_purchased+excluded.credits_purchased,updated_at=now();
  insert into public.bripta_sms_topups(business_id,credits,customer_amount_paid,customer_reference,note)
  values(p_business_id,p_credits,p_customer_amount_paid,p_customer_reference,p_note);
  select greatest(0,credits_purchased-credits_used) into v_remaining
  from public.bripta_sms_wallets where business_id=p_business_id;
  return jsonb_build_object('ok',true,'credits_added',p_credits,'remaining',v_remaining);
end;
$$;

revoke all on function public.bripta_claim_repayment_sms(uuid) from public,anon,authenticated;
revoke all on function public.bripta_complete_repayment_sms(uuid,text,text,jsonb,text,boolean) from public,anon,authenticated;
revoke all on function public.bripta_claim_test_sms(text,text) from public,anon,authenticated;
revoke all on function public.bripta_claim_client_onboarding_sms(uuid) from public,anon,authenticated;
revoke all on function public.bripta_owner_add_sms_credits(text,integer,numeric,text,text) from public,anon,authenticated;
grant execute on function public.bripta_claim_repayment_sms(uuid) to service_role;
grant execute on function public.bripta_complete_repayment_sms(uuid,text,text,jsonb,text,boolean) to service_role;
grant execute on function public.bripta_claim_test_sms(text,text) to service_role;
grant execute on function public.bripta_claim_client_onboarding_sms(uuid) to service_role;
grant execute on function public.bripta_owner_add_sms_credits(text,integer,numeric,text,text) to service_role;

commit;

select
  'Bripta TalkSasa SMS wallet is ready' as result,
  false as financial_data_changed,
  false as loan_balances_changed,
  false as historical_sms_created;
