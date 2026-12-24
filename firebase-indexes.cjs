// node firebase-indexes.cjs existing-rules.json > merged-rules.json
// This only merges indexes into an exported RTDB rules file. No network or deployment.
const fs=require("node:fs");
const indexes={
"videos":["driveFileId","ownerId","channelId","publishedAt","scheduledAt","views","videoType","title"],
"channels":["ownerId","username","name"],
"videoSummaries":["channelId","publishedAt","views","videoType","title"],
"videoComments/$videoId":["createdAt","likes"],
"communityPosts/$channelId":["createdAt"],
"users/$uid/notifications":["createdAt","read"],
"forums/groups/$group/posts":["createdAt"],
"thovidAdRequests":["ownerId","status"],
"games":["ownerId","channelId","createdAt"]
};
function merge(document){
if(!document.rules||typeof document.rules!=="object")throw Error("Expected an exported Firebase Realtime Database rules JSON file.");
for(const [path,fields] of Object.entries(indexes)){
let node=document.rules;
for(const key of path.split("/")){
const name=key.startsWith("$")?Object.keys(node).find(n=>n.startsWith("$"))||key:key;
node=node[name]??={};
}
const previous=node[".indexOn"]||[];
node[".indexOn"]=[...new Set([].concat(previous,fields))];
}
return document;
}
module.exports=merge;
if(require.main===module)console.log(JSON.stringify(merge(JSON.parse(fs.readFileSync(process.argv[2],"utf8"))),null,2));
