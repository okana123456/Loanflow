const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const path=require('node:path');

const html=fs.readFileSync(path.join(__dirname,'../index.html'),'utf8');
const gateStart=html.indexOf('function isServiceBillingUser(){');
const gateEnd=html.indexOf('\nfunction serviceBillingCacheKey()',gateStart);
const renderStart=html.indexOf('function removeServiceBillingOverlay(){');
const renderEnd=html.indexOf('\nasync function startServiceBillingPayment(',renderStart);
assert.ok(gateStart>=0&&gateEnd>gateStart&&renderStart>=0&&renderEnd>renderStart);

const nodes=[];
const document={
  getElementById:id=>nodes.find(node=>node.id===id)||null,
  createElement:()=>({}),
  body:{appendChild(node){node.remove=()=>nodes.splice(nodes.indexOf(node),1);nodes.push(node);}}
};
const context=vm.createContext({
  currentUser:null,document,
  hasRole(...roles){return roles.some(role=>context.currentUser?.role?.split(',').includes(role));},
  isBeforeServiceBillingStart:()=>false,
  serviceBilling:{paid:false,locked:true,reminder:true,cycleMonth:'2027-01-01',row:null},
  localStorage:{getItem:()=>null},
  fmtDate:date=>date,serviceBillingDueDate:()=> '2027-01-21',
  serviceBillingAmount:()=>3000,serviceBillingMonth:()=> '2027-01-01'
});
vm.runInContext(html.slice(gateStart,gateEnd)+html.slice(renderStart,renderEnd),context);

context.currentUser={role:'branch_manager'};
context.renderServiceBillingOverlay();
assert.equal(nodes.length,0,'branch manager must not see the payment reminder or lock');
context.currentUser={role:'loan_officer'};
context.renderServiceBillingOverlay();
assert.equal(nodes.length,0,'loan officer must not see the payment reminder');
context.currentUser={role:'admin'};
context.renderServiceBillingOverlay();
assert.equal(nodes.length,1,'admin must still see the overdue payment overlay');
context.currentUser={role:'branch_manager'};
context.renderServiceBillingOverlay();
assert.equal(nodes.length,0,'a role change must remove an existing overlay');
console.log('PASS: Subscription payment notices appear only for admins.');
