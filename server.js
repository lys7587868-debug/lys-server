// Server online: chuyển tiếp tin nhắn + ghi nhận người chơi + bảng xếp hạng TOP 4 toàn server
// Chạy: npm i ws && node server.js
const {WebSocketServer}=require('ws');
const fs=require('fs');
const PORT=process.env.PORT||8080;
const FILE='players.json';
let BLOB=process.env.BLOB_ID||'';          // (tuỳ chọn) id lưu lâu dài trên jsonblob.com
let DB={};                                  // tất cả người chơi đã từng vào (để admin xem map)
let TOP={g:[],c:[],l:[],r:[]};              // chỉ giữ 4 người đứng đầu mỗi bảng
let dirty=false;
const H={'Content-Type':'application/json','Accept':'application/json'};
const API='https://jsonblob.com/api/jsonBlob';
const CATS={g:s=>s.g|0,c:s=>s.c|0,l:s=>s.l|0,r:s=>(s.r||[]).length};

function apply(d){
  if(!d||typeof d!=='object')return;
  if(d.P){DB=Object.assign({},d.P,DB);if(d.T)for(const c in TOP)if(Array.isArray(d.T[c]))TOP[c]=d.T[c].slice(0,4)}
  else DB=Object.assign({},d,DB);
}
try{apply(JSON.parse(fs.readFileSync(FILE,'utf8')))}catch(e){}
async function loadRemote(){
  if(!BLOB||typeof fetch!=='function')return;
  try{const r=await fetch(API+'/'+BLOB,{headers:H});if(r.ok){apply(await r.json());console.log('Đã tải',Object.keys(DB).length,'người chơi')}}
  catch(e){console.log('Không tải được dữ liệu:',e.message)}
}
async function saveRemote(){
  const body=JSON.stringify({P:DB,T:TOP});
  try{fs.writeFileSync(FILE,body)}catch(e){}
  if(typeof fetch!=='function')return;
  try{
    if(!BLOB){
      const r=await fetch(API,{method:'POST',headers:H,body});
      BLOB=(r.headers.get('location')||'').split('/').pop();
      if(BLOB)console.log('>>> BLOB_ID =',BLOB,'  (hãy đặt biến môi trường BLOB_ID này trên Render để lưu lâu dài)');
    }else await fetch(API+'/'+BLOB,{method:'PUT',headers:H,body});
  }catch(e){console.log('Không lưu được dữ liệu:',e.message)}
}

const wss=new WebSocketServer({port:PORT,maxPayload:4096});
const online=k=>{for(const c of wss.clients)if(c.k===k&&c.readyState===1)return true;return false};
const roster=()=>Object.keys(DB).slice(0,800).map(k=>Object.assign({k,on:online(k)?1:0},DB[k]));
const num=(v,a,b)=>Math.max(a,Math.min(b,Math.floor(+v||0)));
const topMsg=()=>JSON.stringify({t:'top',T:TOP});

// Ghi nhận người chơi vào TOP 4 (nếu đủ điều kiện). Người bị đẩy khỏi top 4 sẽ bị xoá khỏi bảng.
function updateTop(rec){
  let changed=false;
  for(const c in CATS){
    const old=TOP[c].find(x=>x.k===rec.k),rest=TOP[c].filter(x=>x.k!==rec.k);
    const cand=Object.assign({},rec,{at:old?old.at:Date.now()});
    const nl=(CATS[c](rec)>0?rest.concat([cand]):rest).sort((a,b)=>CATS[c](b)-CATS[c](a)||a.at-b.at).slice(0,4);
    if(JSON.stringify(nl)!==JSON.stringify(TOP[c])){TOP[c]=nl;changed=true}
  }
  if(changed){dirty=true;const m=topMsg();for(const c of wss.clients)if(c.readyState===1)c.send(m)}
}

wss.on('connection',ws=>{
  ws.send(topMsg());
  ws.on('message',d=>{
    const raw=d.toString();let o;try{o=JSON.parse(raw)}catch(e){return}
    if(!o||typeof o!=='object')return;
    if(o.t==='stat'){                                  // người chơi báo chỉ số của mình
      const k=String(o.k||'').toLowerCase().slice(0,24);if(!k)return;
      ws.k=k;const old=DB[k]||{};
      const gk=String(o.gk||'').toLowerCase().slice(0,24);if(gk&&gk!==k&&DB[gk]){delete DB[gk];for(const c in TOP)TOP[c]=TOP[c].filter(x=>x.k!==gk);dirty=true}   // khách vừa đăng ký: gộp vào tài khoản
      const rec={k,n:String(o.nm||k).slice(0,20),g:num(o.g,0,1e9),c:num(o.c,0,1e7),l:num(o.l,1,9999),
        r:(Array.isArray(o.r)?o.r:[]).slice(0,10).map(x=>String(x).slice(0,30))};
      DB[k]=Object.assign({},rec,{m:String(o.m||old.m||'').slice(0,20),ad:o.ad?1:0,t:Date.now()});delete DB[k].k;
      dirty=true;if(!o.ad)updateTop(rec);return;
    }
    if(o.t==='roster?'){ws.send(JSON.stringify({t:'roster',L:roster()}));return}
    if(o.t==='top?'){ws.send(topMsg());return}
    if(o.t==='pos'&&ws.k&&DB[ws.k]){DB[ws.k].m=String(o.map||'').slice(0,20);DB[ws.k].t=Date.now();dirty=true}
    for(const c of wss.clients)if(c!==ws&&c.readyState===1)c.send(raw);   // chuyển tiếp như cũ
  });
  ws.on('close',()=>{if(ws.k&&DB[ws.k]){DB[ws.k].t=Date.now();dirty=true}});
});

setInterval(()=>{                                      // xoá người chơi quá 30 ngày không vào + lưu
  const lim=Date.now()-30*864e5;
  for(const k in DB)if((DB[k].t||0)<lim)delete DB[k];
  for(const c in TOP)TOP[c]=TOP[c].filter(x=>DB[x.k]);
  if(dirty){dirty=false;saveRemote()}
},60000);
loadRemote().then(()=>console.log('Server online cổng',PORT));
