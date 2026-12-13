const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');

const html=fs.readFileSync(new URL('../index.html',`file://${__filename.replace(/\\/g,'/')}`),'utf8');
const start=html.indexOf('async function fetchBriptaPortfolioRows(');
const end=html.indexOf('\nasync function fetchBriptaTableOptimized(',start);
assert.ok(start>=0&&end>start);

async function check({role,branch,missing=false}){
  const calls=[];
  let fallback=0;
  const context=vm.createContext({
    selectedBranchId:branch,currentUser:{id:'staff-1',role},
    hasRole(...roles){return role.split(',').some(value=>roles.includes(value));},
    isBriptaOfficerOnly(){return false;},
    fetchPagedBusinessRows:async()=>{fallback++;return {data:[{id:'fallback'}],error:null};},
    supabaseClient:{rpc:async(name,args)=>{
      calls.push({name,args});
      if(missing)return {data:null,error:{code:'PGRST202',message:'missing function'}};
      return {data:{staff_id:'staff-1',rows:[{id:'repayment'}],next_after:null},error:null};
    }},
  });
  vm.runInContext(html.slice(start,end),context);
  const result=await context.fetchBriptaPortfolioRows('loan_repayments',null,null);
  return {calls,fallback,result};
}

(async()=>{
  const admin=await check({role:'admin',branch:null});
  assert.equal(admin.calls.length,1);
  assert.equal(admin.calls[0].name,'bripta_manager_repayment_page');
  assert.equal(admin.calls[0].args.p_branch,null);
  assert.equal(admin.fallback,0);
  assert.equal(admin.result.data[0].id,'repayment');
  const manager=await check({role:'branch_manager,loan_officer',branch:'mbita'});
  assert.equal(manager.calls[0].args.p_branch,'mbita');
  const older=await check({role:'admin',branch:null,missing:true});
  assert.equal(older.fallback,1);
  console.log('PASS: admin and manager repayment reads use scoped pages; older installations retain their prior path.');
})().catch(error=>{console.error(error);process.exitCode=1;});
