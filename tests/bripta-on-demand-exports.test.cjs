const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const vm=require('node:vm');

const html=fs.readFileSync(path.join(__dirname,'../index.html'),'utf8');
const start=html.indexOf('let briptaExcelLibraryPromise;');
const end=html.indexOf('// ═══ STATE ═══',start);
assert.ok(start>0&&end>start);
const urls=[];
const window={};
const document={
  createElement(){return {};},
  head:{appendChild(script){
    urls.push(script.src);
    queueMicrotask(()=>{
      if(script.src.includes('xlsx'))window.XLSX={utils:{}};
      if(script.src.includes('jspdf.umd'))window.jspdf={jsPDF:{API:{}}};
      if(script.src.includes('autotable'))window.jspdf.jsPDF.API.autoTable=()=>{};
      script.onload();
    });
  }}
};
const context=vm.createContext({window,document,Promise,Error});
vm.runInContext(html.slice(start,end),context);
assert.equal(urls.length,0,'export libraries must not load during startup');

(async()=>{
  const [excel1,excel2]=await Promise.all([
    vm.runInContext('ensureExcelLibrary()',context),
    vm.runInContext('ensureExcelLibrary()',context)
  ]);
  assert.equal(excel1,excel2);
  assert.equal(urls.filter(url=>url.includes('xlsx')).length,1,'concurrent exports load Excel once');
  await vm.runInContext('ensurePdfLibrary()',context);
  assert.equal(urls.filter(url=>url.includes('jspdf')).length,2,'PDF core and table plugin load in order');
  assert.ok(urls.findIndex(url=>url.includes('jspdf.umd'))<urls.findIndex(url=>url.includes('autotable')));
  console.log('PASS: no export download at startup; concurrent Excel loads once; PDF plugin follows PDF core.');
})().catch(error=>{console.error(error);process.exitCode=1;});
