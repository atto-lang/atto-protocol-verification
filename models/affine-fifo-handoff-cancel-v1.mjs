// Independent bounded ownership handoff oracle, companion to reference-v1.mjs.
// Node: node models/affine-fifo-handoff-cancel-v1.mjs
// Atomic abstract transitions; not a production runtime or unbounded theorem.
function verifyOwnershipHandoff(){
 const assert=(p,m)=>{if(!p)throw Error(m)};
 const initial=()=>({sender:3,queue:[],receiver:0,disposed:0,cancelled:0});
 const key=s=>JSON.stringify(s);
 function transition(s,e,cap,mutant){
  const n={...s,queue:[...s.queue]}, b=1<<e.i;
  if(e.kind==="send"){
   if(!(s.sender&b)||(s.cancelled&b))return n;
   if(s.queue.length>=cap){if(mutant==="consume_on_full")n.sender&=~b;return n;}
   n.queue.push(e.i);if(mutant!=="retain_sender")n.sender&=~b;
  }else if(e.kind==="receive"){
   if(s.queue[0]!==e.i)return n;
   n.queue.shift();n.receiver|=b;
  }else if(e.kind==="cancel"){
   n.cancelled|=b;
   if(mutant==="reclaim_committed"&&!(s.sender&b)&&!(s.disposed&b))n.sender|=b;
  }else if(e.kind==="drop"){
   if(!(s.receiver&b))return n;
   n.receiver&=~b;n.disposed|=b;
   if(mutant==="resurrect_drop")n.sender|=b;
  }else if(e.kind==="abandon"){
   if((s.sender&b)&&(s.cancelled&b)){n.sender&=~b;n.disposed|=b;}
  }
  return n;
 }
 function check(s,n,e,cap){
  if(n.queue.length>cap||new Set(n.queue).size!==n.queue.length)return "bounded unique queue";
  for(let i=0;i<2;i++){
   const b=1<<i, locations=[!!(n.sender&b),n.queue.includes(i),!!(n.receiver&b),!!(n.disposed&b)];
   if(locations.filter(Boolean).length!==1)return "exclusive ownership and conservation";
  }
  if((s.disposed&n.disposed)!==s.disposed)return "terminal disposal";
  if((s.cancelled&n.cancelled)!==s.cancelled)return "sticky cancellation";
  if(e.kind==="cancel"&&(s.sender!==n.sender||s.receiver!==n.receiver||s.disposed!==n.disposed||JSON.stringify(s.queue)!==JSON.stringify(n.queue)))return "cancel cannot reclaim committed send";
  if(e.kind==="send"&&s.queue.length===cap&&key(s)!==key(n))return "full queue failure atomicity";
  return null;
 }
 const events=["send","receive","cancel","drop","abandon"].flatMap(kind=>[0,1].map(i=>({kind,i})));
 function explore(cap,mutant){
  const start=initial(), seen=new Map([[key(start),[]]]), work=[start];let edges=0;
  for(let k=0;k<work.length;k++)for(const e of events){
   const s=work[k],n=transition(s,e,cap,mutant),trace=[...seen.get(key(s)),e];edges++;
   const violation=check(s,n,e,cap);if(violation)return {states:seen.size,edges,violation,trace};
   if(!seen.has(key(n))){if(seen.size>=10000)throw Error("unknown: state budget exhausted");seen.set(key(n),trace);work.push(n);}
  }
  return {states:seen.size,edges,violation:null};
 }
 const cases=[1,2].map(cap=>({cap,...explore(cap,null)}));
 for(const c of cases)assert(!c.violation,"reference invariant failure");
 const controls=["consume_on_full","retain_sender","reclaim_committed","resurrect_drop"].map(mutant=>({mutant,...explore(1,mutant)}));
 for(const c of controls)assert(c.violation,"undetected mutant "+c.mutant);
 return {scope:"finite host model; two payloads, FIFO capacity 1-2, atomic operations; no runtime refinement or liveness",cases,controls};
}
console.log(JSON.stringify(verifyOwnershipHandoff(),null,2));
