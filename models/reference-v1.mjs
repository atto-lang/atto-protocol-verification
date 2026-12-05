// Two participants, two bounded reliable FIFO channels, finite alphabets; no fairness, partitions, unbounded liveness or compiler proof. Complements synchronous atto-source.rs#1439 and projection atto-spec#525.
// Run with Node.js: node models/reference-v1.mjs
function asyncProduct(left,right,capacity,budget){
 if(!Number.isInteger(capacity)||capacity<1||capacity>3||!Number.isInteger(budget)||budget<1||budget>10000)throw Error("bounds");
 function validate(m){
  if(!m||!Object.hasOwn(m,"s")||Object.keys(m).length>16)throw Error("states");
  let edges=0;for(const v of Object.values(m)){
   if(!v||!Array.isArray(v.edges)||(v.done!==undefined&&typeof v.done!=="boolean")||(v.done&&v.edges.length))throw Error("state");
   edges+=v.edges.length;if(edges>64)throw Error("edge bound");
   for(const e of v.edges)if(!e||!["send","receive"].includes(e.dir)||!["a","b"].includes(e.msg)||typeof e.to!=="string"||!Object.hasOwn(m,e.to))throw Error("edge");
  }
 }
 validate(left);validate(right);
 const start=["s","s",[],[]],key=s=>JSON.stringify(s),seen=new Set([key(start)]),todo=[start],deadlocks=[],orphans=[];let complete=0;
 for(let i=0;i<todo.length;i++){
  const state=todo[i],[a,b,ab,ba]=state,x=left[a],y=right[b];
  if(x.done&&y.done){if(ab.length||ba.length)orphans.push(state);else complete++;continue;}
  const next=[];
  for(let role=0;role<2;role++)for(const e of (role===0?x:y).edges){
   const out=role===0?ab:ba,inc=role===0?ba:ab;
   if(e.dir==="send"&&out.length>=capacity)continue;
   if(e.dir==="receive"&&inc[0]!==e.msg)continue;
   const n=[a,b,[...ab],[...ba]];n[role]=e.to;
   if(e.dir==="send")n[role+2].push(e.msg);else n[3-role].shift();
   next.push(n);
  }
  if(!next.length)deadlocks.push(state);
  for(const n of next){const k=key(n);if(!seen.has(k)){if(seen.size===budget)return {status:"unknown",states:seen.size,deadlocks,orphans,complete};seen.add(k);todo.push(n);}}
 }
 return {status:"exhausted",states:seen.size,deadlocks,orphans,complete};
}
function protocolTest(){
 const check=(p,m)=>{if(!p)throw Error(m)},e=(dir,msg,to)=>({dir,msg,to}),end={done:true,edges:[]};
 const l={s:{edges:[e("send","a","w")]},w:{edges:[e("receive","b","d")]},d:end},r={s:{edges:[e("receive","a","w")]},w:{edges:[e("send","b","d")]},d:end};
 let z=asyncProduct(l,r,1,100);check(z.status==="exhausted"&&z.complete===1&&!z.deadlocks.length&&!z.orphans.length,"request response");
 const both={s:{edges:[e("send","a","w")]},w:{edges:[e("send","b","d")]},d:end};
 z=asyncProduct(both,both,1,100);check(z.deadlocks.length>0,"capacity deadlock");
 z=asyncProduct(both,both,2,100);check(z.orphans.length>0&&!z.deadlocks.length,"orphan messages");
 const recv={s:{edges:[e("receive","b","d")]},d:end};
 z=asyncProduct({s:{edges:[e("send","a","d")]},d:end},recv,1,100);check(z.deadlocks.length===1,"FIFO wrong head");
 z=asyncProduct(l,r,1,1);check(z.status==="unknown","budget exhaustion");
 const loop={s:{edges:[e("send","a","s"),e("receive","a","s")]}};
 z=asyncProduct(loop,loop,1,100);check(z.status==="exhausted"&&!z.complete,"cyclic exploration is not termination proof");
 let rejects=0;for(const args of [[l,r,0,100],[{...l,w:{edges:[e("receive","b","missing")]}},r,1,100]])try{asyncProduct(...args)}catch{rejects++}check(rejects===2,"invalid inputs");
 return 8;
}
console.log(JSON.stringify({cases:protocolTest(),evidence:'finite_host_model_only'}));
