export default {async fetch(request){
  const path=new URL(request.url).pathname;
  if(path==="/mcp" && request.method==="POST"){
    const {id,method,params}=await request.json();
    let result;
    if(method==="server/discover")result={supportedVersions:["2026-07-28"],capabilities:{tools:{}}};
    else if(method==="initialize")result={protocolVersion:params.protocolVersion,capabilities:{tools:{}},serverInfo:{name:"AFV",version:"1"}};
    else if(method==="tools/list")result={tools};
    else if(method==="tools/call"){
      try{
        const data=invoke(financialData,params.name,params.arguments||{});
        result={content:[{type:"text",text:JSON.stringify(data)}]};
      }catch(e){result={isError:true,content:[{type:"text",text:e.message}]};}
    }else if(method.startsWith("notifications/"))return new Response(null,{status:202});
    else return Response.json({jsonrpc:"2.0",id,error:{code:-32601,message:"Method not found"}});
    return Response.json({jsonrpc:"2.0",id,result});
  }
  if(path!=="/")return new Response("Missing resource",{status:404});
  return new Response(renderPage(financialData),{headers:{"Content-Type":"text/html; charset=utf-8",
    "Cache-Control":"private, no-store","X-Content-Type-Options":"nosniff",
    "Content-Security-Policy":"default-src 'none'; img-src data:; style-src 'unsafe-inline'; script-src 'unsafe-inline'; base-uri 'none'; form-action 'none'"}});
}};
