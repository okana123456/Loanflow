import {PGlite} from '../.recovery-test-runtime/node_modules/@electric-sql/pglite/dist/index.js';
import {readFileSync} from 'node:fs';
import assert from 'node:assert/strict';

const db=new PGlite();
const biz='BIZ-B3F5E5D9';
const id=n=>`00000000-0000-4000-8000-${String(n).padStart(12,'0')}`;
try{
  await db.exec(`
    create role authenticated; create role anon; create schema auth;
    create function auth.jwt() returns jsonb language sql stable as $$
      select coalesce(nullif(current_setting('request.jwt.claims',true),''),'{}')::jsonb$$;
    create function auth.uid() returns uuid language sql stable as $$select (auth.jwt()->>'sub')::uuid$$;
    grant usage on schema public,auth to authenticated,anon;
    create table loan_staff(id uuid primary key,auth_user_id uuid,email text,role text,business_id text,branch_id uuid,is_active boolean);
    create table bripta_branches(id uuid primary key,business_id text);
    create table bripta_staff_permissions(staff_id uuid,business_id text,view_accounting boolean);
    create table bripta_expenses(id uuid primary key,business_id text,branch_id uuid,expense_date date,amount numeric,status text);
    create table loans(id uuid primary key,business_id text,branch_id uuid,loan_officer_id uuid,total_interest numeric,total_payable numeric);
    create table loan_repayments(id uuid primary key,loan_id uuid,business_id text,branch_id uuid,
      payment_date timestamptz,amount numeric,loan_portion numeric,interest_portion numeric,penalty_portion numeric);
  `);
  await db.query('insert into loan_staff values($1,$1,$2,$3,$4,$5,true)',[id(11),'admin@test.invalid','admin',biz,id(1)]);
  await db.query('insert into loan_staff values($1,$1,$2,$3,$4,$5,true)',[id(12),'manager@test.invalid','branch_manager',biz,id(1)]);
  await db.query('insert into loan_staff values($1,$1,$2,$3,$4,$5,true)',[id(13),'other@test.invalid','admin','OTHER',id(2)]);
  await db.exec(`insert into bripta_branches values('${id(1)}','${biz}'),('${id(2)}','${biz}');`);
  await db.exec(`insert into bripta_expenses values
    ('${id(51)}','${biz}','${id(1)}','2026-12-01',30,'approved'),
    ('${id(52)}','${biz}','${id(1)}','2026-12-02',50,'pending'),
    ('${id(53)}','${biz}','${id(2)}','2026-12-02',20,'paid');`);
  await db.exec(`insert into loans values
    ('${id(21)}','${biz}','${id(1)}','${id(31)}',25,100),
    ('${id(22)}','${biz}','${id(2)}','${id(32)}',20,100),
    ('${id(23)}','OTHER','${id(2)}','${id(33)}',20,100);
    insert into loan_repayments values
    ('${id(41)}','${id(21)}','${biz}','${id(1)}','2026-12-01T20:00:00Z',100,100,25,0),
    ('${id(42)}','${id(21)}','${biz}','${id(1)}','2026-12-02T20:00:00Z',40,40,0,5),
    ('${id(43)}','${id(22)}','${biz}','${id(2)}','2026-12-02T09:00:00Z',50,50,10,0),
    ('${id(44)}','${id(23)}','OTHER','${id(2)}','2026-12-02T09:00:00Z',50,50,10,0);
  `);
  const migration=readFileSync(new URL('../bripta-accounting-repayment-summary-20261207.sql',import.meta.url),'utf8');
  await db.exec(migration); await db.exec(migration);
  const login=async n=>{
    await db.exec('reset role');
    await db.query("select set_config('request.jwt.claims',$1,false)",[JSON.stringify({sub:id(n),email:`${n===11?'admin':n===12?'manager':'other'}@test.invalid`})]);
    await db.exec('set role authenticated');
  };
  const summary=async(branch=null,start='2026-12-01',end='2026-12-02')=>(
    await db.query('select public.bripta_accounting_repayment_summary($1,$2,$3) result',[start,end,branch])
  ).rows[0].result;
  await login(11);
  let result=await summary(id(1));
  assert.equal(result.repayment_count,2);
  assert.equal(Number(result.rows[0].interest_collected),33.75,'stored interest plus legacy ratio fallback');
  assert.equal(Number(result.rows[0].penalties_collected),5);
  assert.equal(Number(result.rows[0].principal_recovered),101.25);
  assert.equal(Number(result.approved_expenses),30,'only approved branch expenses reduce profit');
  result=await summary();
  assert.equal(result.repayment_count,3,'admin sees both Bripta branches, not other businesses');
  assert.equal(Number(result.approved_expenses),50,'all branches include both approved expenses');
  assert.equal((await summary(null,'2026-12-01','2026-12-01')).repayment_count,1,'Kenya date boundary');
  await login(12);
  assert.equal((await summary()).repayment_count,2,'manager stays in own branch');
  await assert.rejects(()=>summary(id(2)),/Branch access/);
  await login(13);
  await assert.rejects(()=>summary(),/Accounting permission/);
  await db.exec('reset role; set role anon');
  await assert.rejects(()=>summary(),/permission denied/);
  console.log('PASS: all-time repayment totals, interest fallback, Kenya dates, branch and business isolation, permissions, idempotent migration.');
}finally{await db.close();}
