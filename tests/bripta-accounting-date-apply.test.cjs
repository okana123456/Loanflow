const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const vm=require('node:vm');

const html=fs.readFileSync(path.join(__dirname,'../index.html'),'utf8');
const start=html.indexOf('function getDateFilterHtml(');
const end=html.indexOf('function expenseDateBounds(',start);
assert.ok(start>=0&&end>start);

let finishRender;
let renderCount=0;
const warnings=[];
const button={disabled:false,textContent:'Apply',isConnected:true};
const fields={accountingStart:{value:'2026-11-01'},accountingEnd:{value:'2026-11-30'},accountingApply:button};
const context=vm.createContext({
  appFilters:{accounting:{type:'custom',start:'',end:''}},
  document:{getElementById:id=>fields[id]},
  renderAccountingLegacy:()=>{renderCount++;return new Promise(resolve=>{finishRender=resolve;});},
  toast:message=>warnings.push(message)
});
vm.runInContext(html.slice(start,end),context);

(async()=>{
  const pending=context.applyCustomDate('accounting');
  assert.equal(renderCount,1);
  assert.equal(button.disabled,true);
  assert.equal(button.textContent,'Applying...');
  assert.equal(context.appFilters.accounting.start,'2026-11-01');
  assert.equal(context.appFilters.accounting.end,'2026-11-30');
  finishRender();
  await pending;
  assert.equal(button.disabled,false);
  assert.equal(button.textContent,'Apply');

  fields.accountingEnd.value='2026-10-31';
  await context.applyCustomDate('accounting');
  assert.equal(renderCount,1);
  assert.equal(warnings.at(-1),'Choose a valid date range');
  assert.equal(context.appFilters.accounting.end,'2026-11-30');
  console.log('PASS: Accounting Apply submits the custom range, shows progress and rejects invalid dates.');
})().catch(error=>{console.error(error);process.exitCode=1;});
