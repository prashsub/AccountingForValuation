import {readFileSync,writeFileSync,mkdirSync} from "node:fs";
import {resolve,dirname} from "node:path";
import {fileURLToPath} from "node:url";
import {panel,financial} from "./research.mjs";

const [mode,src,out]=process.argv.slice(2);
if(!["local","site"].includes(mode)||!src||!out)throw Error("Choose local or site, a checked export and an output path");
const load=n=>readFileSync(resolve(dirname(fileURLToPath(import.meta.url)),n),"utf8");
const input=panel(JSON.parse(readFileSync(src,"utf8")));
const template=load("index.html");
function renderPage(data){
  return template.replace("/*SNAPSHOT*/",()=>JSON.stringify(data).replaceAll("<","\\u003c"));
}
const code=mode==="local"?renderPage(input):
  load("research.mjs")+"\nconst financialData="+JSON.stringify(financial(input))+
  ";\nconst template="+JSON.stringify(template)+";\n"+renderPage.toString()+"\n"+load("worker.mjs");
mkdirSync(dirname(out),{recursive:true});
writeFileSync(out,code);
console.log(mode,input.periods.length,"cutoffs,",input.rows.length,"issuer / hurdle observations");
