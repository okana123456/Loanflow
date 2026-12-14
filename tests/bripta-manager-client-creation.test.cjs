const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');

const html=fs.readFileSync(new URL('../index.html',`file://${__filename.replace(/\\/g,'/')}`),'utf8');
const start=html.indexOf('async function openAddClientModal(){');
const end=html.indexOf('\nasync function saveClient(){',start);
assert.ok(start>=0&&end>start);
let modal='';
const george={id:'george',name:'George Majwa',role:'branch_manager',branch_id:'mbita'};
const query={select(){return query;},eq(){return query;},then(resolve){return Promise.resolve({data:[
  george,
  {id:'james',name:'James Opiyo',role:'loan_officer',branch_id:'mbita'},
  {id:'admin',name:'Admin',role:'admin',branch_id:'mbita'},
],error:null}).then(resolve);}};
const context=vm.createContext({
  sb:()=>query,BRIPTA_BUSINESS_ID:'BIZ-B3F5E5D9',currentUser:george,selectedBranchId:'mbita',
  hasRole(...roles){return george.role.split(',').some(role=>roles.includes(role));},
  clientDocumentInputs:()=>'',branchOptions:()=>'<option value="mbita">Mbita</option>',
  escapeHtml:s=>s,openModal:html=>{modal=html;},toast(){},REGISTRATION_FEE:200,
});
vm.runInContext(html.slice(start,end),context);
context.openAddClientModal().then(()=>{
  assert.match(modal,/<option value="george" selected>George Majwa \(branch_manager\)<\/option>/);
  assert.match(modal,/<option value="james" >James Opiyo \(loan_officer\)<\/option>/);
  assert.doesNotMatch(modal,/option value="admin"/);
  assert.match(modal,/Branch \*/);
  console.log('PASS: Mbita branch manager can assign a new client to his own portfolio.');
}).catch(error=>{console.error(error);process.exitCode=1;});
