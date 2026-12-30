const assert=require("node:assert/strict"),fs=require("node:fs");
const code=fs.readFileSync(__dirname+"/server.js","utf8");
let channel={ownerId:"u"};
const db={ref:()=>({child:()=>({get:async()=>({val:()=>channel})})})};
const src=code.slice(code.indexOf("function unavailable("),code.indexOf("const premiumVideoLookupInflight"));
const playable=Function("firebaseAdmin",src+";return playable")({database:()=>db});
(async()=>{
 const v={channelId:"c",ownerId:"u"};
 assert(await playable(v));
 for(const x of [{private:true},{visibility:"private"},{banned:true,ban:{expiresAt:0}},{terminated:true},{scheduledAt:Date.now()+10000},{ownerId:"wrong"}])assert(!await playable({...v,...x}));
 assert(!await playable(null));
 assert(!await playable({...v,visibility:"unlisted"},true));
 assert(await playable({...v,visibility:"unlisted"}));
 channel.banned=true;assert(!await playable(v));
 channel=null;assert(!await playable(v));
 assert(!code.includes("makePublic(videoMeta.id)"));
 assert(!code.includes("makePublic(saved.id)"));
 console.log("Server checks passed");
})().catch(e=>{console.error(e);process.exitCode=1});
