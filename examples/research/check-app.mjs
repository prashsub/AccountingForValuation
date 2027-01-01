import {pathToFileURL} from 'node:url';
import {readFileSync} from 'node:fs';
import assert from 'node:assert/strict';
import vm from 'node:vm';
const worker = (await import(pathToFileURL(process.argv[2]))).default;
const res = await worker.fetch(new Request('https://test.invalid/'));
assert.equal(res.status,200);
const hosted=await res.text();
const local=readFileSync(process.argv[3],'utf8');
assert(!hosted.includes('"comparable_close":'));
assert(!hosted.includes('"session_date":'));
assert(!hosted.includes('"growth":'));
function check(page,live) {
 const items=new Map();
 function el(id){
  if (!items.has(id)) items.set(id,{id,value:id==='date'?'2026-12-30':'',children:[],querySelectorAll(){return []}});
  return items.get(id)
 }
 const context=vm.createContext({document:{getElementById:el},localStorage:{getItem(){return null},setItem(){}},innerWidth:1250});
 const exec=s=>vm.runInContext(s,context);
 exec(page.split('<script>')[1].split('</script>')[0]);
 assert(el('detail').innerHTML.includes('Growth sustainability'));
 assert(el('count').textContent.includes('500 companies'));
 assert.equal(exec("market"),live);
 if(live){
  el('filter').value='A';exec('refresh()');assert(el('count').textContent.startsWith('224 '));
  el('filter').value='B';exec('refresh()');assert(el('count').textContent.startsWith('53 '));
 }
 el('reset').onclick();el('query').value='MSFT';exec('refresh()');
 assert(el('count').textContent.startsWith('1 '));
 assert(el('detail').innerHTML.includes('Microsoft'));
 el('watch').onclick();exec('mode="Watchlist";refresh()');assert(el('count').textContent.startsWith('1 '));
 el('reset').onclick();
 exec("for(const when of periods)for(const h of [8,10,12]){rate=h;$('date').value=when;refresh()}");
 exec('mode="Changes";refresh()');
 assert(el('body').innerHTML.includes('data-id'));
 exec('for(const r of data.rows)detail(r,null)');
}
check(local,true); check(hosted,false);
async function ask(method,params){
 const r=await worker.fetch(new Request('https://test.invalid/mcp',{method:'POST',body:JSON.stringify({jsonrpc:'2.0',id:5,method,params})}));
 return (await r.json()).result;
}
assert.equal((await ask('tools/list')).tools.length,5);
for(const name of ['coverage','history','company','changes','screen']){
 const r=await ask('tools/call',{name,arguments:{symbol:'MSFT'}});
 assert(!r.isError);
 assert(!r.content[0].text.includes('comparable_close'));
}
console.log('Both editions passed rendering logic for all rows, filtering, watchlist and five read-only tool calls');
