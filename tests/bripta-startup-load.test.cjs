const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');

const html=fs.readFileSync(new URL('../index.html',`file://${__filename.replace(/\\/g,'/')}`),'utf8');
const start=html.indexOf('function showApp(){');
const end=html.indexOf('\nfunction buildSidebar()',start);
assert.ok(start>=0&&end>start);

async function checkStartup({role,branchId,savedSection=null,branchFails=false}){
  let finishBranch,failBranch;
  const branchReady=new Promise((resolve,reject)=>{finishBranch=resolve;failBranch=reject;});
  const elements=new Map();
  const $=selector=>{
    if(!elements.has(selector))elements.set(selector,{style:{},innerHTML:''});
    return elements.get(selector);
  };
  const visits=[];
  const context=vm.createContext({
    $,currentUser:{id:'staff-1',name:'Staff',role,branch_id:branchId},selectedBranchId:null,
    localStorage:{getItem:key=>key==='bripta_last_section'?savedSection:null},
    setupMobileProtections(){},buildSidebar(){},loadBranchContext:()=>branchReady,
    hasRole(...roles){return role.split(',').some(value=>roles.includes(value));},
    navigateTo(section){visits.push({section,branch:context.selectedBranchId});},
    showLoading(el){el.innerHTML='loading';},loadCachedServiceBilling(){},
    renderServiceBillingOverlay(){},loadServiceBillingStatus(){},
    checkSmsWalletAlert(){},applyRolloverPenalties(){},setTimeout(){},
    console:{warn(){}},
  });
  vm.runInContext(html.slice(start,end),context);
  context.showApp();
  assert.equal(visits.length,0,'do not load portfolio before branch selection');
  if(branchFails)failBranch(new Error('branch lookup failed'));
  else{context.selectedBranchId=branchId;finishBranch();}
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(visits.length,1,'navigate exactly once');
  assert.equal(visits[0].branch,branchId,'read only the selected branch');
  return visits[0].section;
}

(async()=>{
  assert.equal(await checkStartup({role:'branch_manager',branchId:'mbita'}),'dashboard');
  assert.equal(await checkStartup({role:'branch_manager,loan_officer',branchId:'mbita',savedSection:'officer_performance'}),'officer_performance');
  assert.equal(await checkStartup({role:'loan_officer',branchId:'migori',branchFails:true}),'officer_dashboard');
  console.log('PASS: Bripta sign-in waits for branch context and loads one view.');
})().catch(error=>{console.error(error);process.exitCode=1;});
