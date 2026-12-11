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

// Par-inspired FileSession: terminal uniqueness and correlated committed replies.
function verifySessionCompletion(){
 const assert=(p,m)=>{if(!p)throw Error(m)};
 const key=s=>JSON.stringify(s);
 // Single session, two unary transitions (open then close), one restart.
 // generation and ticket identify the precise pending call.
 const initial=()=>({g:0,step:0,phase:"ready",owner:1,pending:0,minted:0,terminal:0,uncertain:false});
 const actions=[{kind:"prepare"},{kind:"admit"},{kind:"commit"},{kind:"cancel"},{kind:"restart"},{kind:"complete"},{kind:"other_select"}];
 for(let g=0;g<=1;g++)for(let step=0;step<2;step++)actions.push({kind:"reply",g,step});
 function transition(s,a,mutant){
  const n={...s};
  const live=!s.terminal;
  switch(a.kind){
   case "prepare":if(live&&s.phase==="ready"&&s.step<2){n.phase="prepared";n.owner=0;n.pending=1;}break;
   case "admit":if(live&&s.phase==="prepared"){n.phase="admitted";if(mutant==="mint_on_admission"){n.owner=1;n.minted++;}}break;
   case "commit":if(live&&s.phase==="admitted")n.phase="committed";break;
   case "reply":
    if(live&&s.phase==="committed"&&(mutant==="wrong_ticket"||a.g===s.g&&a.step===s.step)){
     n.pending=0;n.owner=1;n.minted++;n.step++;n.phase="ready";
    }else if(mutant==="duplicate_reply"&&s.phase==="ready"&&s.step>0&&a.g===s.g&&a.step===s.step-1){n.minted++;}
    break;
   case "complete":if(live&&s.phase==="ready"&&(s.step===2||mutant==="early_complete")){n.owner=0;n.terminal=1;n.phase="completed";}break;
   case "cancel":if(live){n.uncertain=s.phase==="admitted"||s.phase==="committed";n.owner=0;n.pending=0;n.terminal=1;n.phase="aborted";if(mutant==="restore_on_cancel")n.owner=1;}break;
   case "restart":if(s.g===0){n.g=1;if(live){n.uncertain=s.phase==="admitted"||s.phase==="committed";n.owner=0;n.pending=0;n.terminal=1;n.phase="aborted";}}break;
   case "other_select":if(mutant==="consume_loser"&&live&&s.phase==="ready")n.owner=0;break;
  }
  return n;
 }
 function invariant(s,n,a){
  if(n.owner+n.pending+n.terminal!==1)return "linear authority conservation";
  if(n.minted!==n.step||n.step<0||n.step>2)return "successor accounting";
  if(n.phase==="ready"&&n.owner!==1)return "ready must own authority";
  if(["prepared","admitted","committed"].includes(n.phase)&&n.pending!==1)return "pending obligation";
  if(n.phase==="completed"&&n.step!==2)return "terminal completion requires close";
  if(s.terminal&&(n.terminal!==1||n.phase!==s.phase||n.step!==s.step||n.minted!==s.minted||n.uncertain!==s.uncertain))return "terminal absorption";
  if(n.minted!==s.minted&&!(a.kind==="reply"&&s.phase==="committed"&&a.g===s.g&&a.step===s.step))return "mint only correlated committed reply";
  if(a.kind==="other_select"&&key(s)!==key(n))return "unselected endpoint unchanged";
  if(a.kind==="cancel"&&!s.terminal&&["admitted","committed"].includes(s.phase)&&!n.uncertain)return "remote outcome uncertain";
  return null;
 }
 function explore(mutant){
  const s=initial(),seen=new Map([[key(s),[]]]),queue=[s];let edges=0;
  const coverage=new Set();
  for(let i=0;i<queue.length;i++)for(const a of actions){
   const from=queue[i],to=transition(from,a,mutant),trace=[...seen.get(key(from)),a];edges++;
   const violation=invariant(from,to,a);if(violation)return {states:seen.size,edges,violation,trace};
   if(to.phase==="completed")coverage.add("completion");
   if(to.phase==="aborted"&&to.uncertain)coverage.add("uncertain");
   if(to.g===1&&to.phase==="aborted")coverage.add("restart");
   if(a.kind==="reply"&&from.phase==="committed"&&(a.g!==from.g||a.step!==from.step)&&key(from)===key(to))coverage.add("wrong_ticket_ignored");
   if(!seen.has(key(to))){if(seen.size>=10000)throw Error("state budget exhausted");seen.set(key(to),trace);queue.push(to);}
  }
  return {states:seen.size,edges,violation:null,coverage:[...coverage].sort()};
 }
 const reference=explore(null);assert(!reference.violation,"reference invariant failed");assert(reference.coverage.length===4,"vacuous coverage");
 const controls=["mint_on_admission","wrong_ticket","duplicate_reply","early_complete","restore_on_cancel","consume_loser"].map(mutant=>({mutant,...explore(mutant)}));
 for(const c of controls)assert(c.violation,"undetected mutant "+c.mutant);
 return {scope:"finite atomic host model; two unary steps; one restart; no guest, network or unbounded liveness proof",reference,controls};
}
console.log(JSON.stringify(verifySessionCompletion(),null,2));
