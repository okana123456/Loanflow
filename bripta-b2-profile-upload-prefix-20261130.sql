-- Bripta only. Allow new private profile uploads under the working B2 documents prefix while preserving existing photo links.
create or replace function public.bripta_b2_profile_commit(
  p_uid uuid,p_email text,p_client uuid,p_previous text,p_bucket text,p_key text,p_version text,p_sha256 text,p_size integer)
returns table(previous_path text,previous_key text,previous_version text)
language plpgsql volatile security definer set search_path=pg_catalog as $$
declare v_client public.loan_clients%rowtype; v_old public.bripta_b2_profile_photos%rowtype;
  v_actor public.loan_staff%rowtype; v_roles text[];
begin
  perform public.bripta_require_service_role();
  if not public.bripta_document_access_as(p_uid,p_email,p_client) then
    raise exception 'Not authorized for this client' using errcode='42501'; end if;
  v_actor:=public.bripta_document_actor(p_uid,p_email);
  v_roles:=regexp_split_to_array(lower(trim(coalesce(v_actor.role,''))),'\s*,\s*');
  if coalesce(p_bucket,'')='' or p_key !~ '^bripta/(docs|photos)/v1/[0-9a-f-]{36}$' or coalesce(p_version,'')='' or
     p_sha256 !~ '^[0-9a-f]{64}$' or p_size not between 1 and 280000 then
    raise exception 'Invalid profile photo metadata'; end if;
  select * into v_client from public.loan_clients c where c.id=p_client and c.business_id='BIZ-B3F5E5D9' for update;
  if v_client.id is null then raise exception 'Client not found' using errcode='P0002'; end if;
  if not ('admin'=any(v_roles) or 'branch_manager'=any(v_roles) or
          ('loan_officer'=any(v_roles) and v_client.photo_path is null)) then
    raise exception 'Only managers may replace a client photo' using errcode='42501'; end if;
  if coalesce(v_client.photo_path,'') is distinct from coalesce(p_previous,'') then
    raise exception 'Photo changed while uploading' using errcode='40001'; end if;
  select * into v_old from public.bripta_b2_profile_photos p where p.client_id=p_client for update;
  insert into public.bripta_b2_profile_photos as p(client_id,ext_bucket,object_key,ext_version,sha256,size_bytes)
  values(p_client,p_bucket,p_key,p_version,p_sha256,p_size)
  on conflict (client_id) do update set ext_bucket=excluded.ext_bucket,object_key=excluded.object_key,ext_version=excluded.ext_version,
    sha256=excluded.sha256,size_bytes=excluded.size_bytes,uploaded_at=now();
  update public.loan_clients set photo_path='b2' where id=p_client;
  return query select v_client.photo_path,v_old.object_key,v_old.ext_version;
end $$;

select 'profile_commit_accepts_private_prefix' as check_name, pg_get_functiondef(p.oid) like '%bripta/(docs|photos)/v1/%' as passed from pg_proc p join pg_namespace n on n.oid=p.pronamespace where n.nspname='public' and p.proname='bripta_b2_profile_commit';
