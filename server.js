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

// Gộp 2 bản ghi của cùng 1 người: vàng/casino/level chỉ tăng, bộ sưu tập giữ bản nhiều món hơn
function mergeRec(a,b){
  if(!a)return b;if(!b)return a;
  const ra=a.r||[],rb=b.r||[];
  return Object.assign({},a,b,{g:Math.max(a.g|0,b.g|0),c:Math.max(a.c|0,b.c|0),l:Math.max(a.l|0,b.l|0,1),r:rb.length>ra.length?rb:ra,t:Math.max(a.t||0,b.t||0)});
}
function apply(d){
  if(!d||typeof d!=='object')return;
  if(d.B&&!BLOB)BLOB=String(d.B);
  const src=d.P?d.P:d;
  for(const k in src)if(src[k]&&typeof src[k]==='object')DB[k]=mergeRec(DB[k],src[k]);
}
const UP_URL=(process.env.UPSTASH_REDIS_REST_URL||'').replace(/\/$/,''),UP_TOK=process.env.UPSTASH_REDIS_REST_TOKEN||'',UP=!!(UP_URL&&UP_TOK),UP_KEY='lys_db';
async function upCmd(cmd){const r=await fetch(UP_URL,{method:'POST',headers:{Authorization:'Bearer '+UP_TOK,'Content-Type':'application/json'},body:JSON.stringify(cmd)});const j=await r.json();if(!r.ok||j.error)throw new Error('Upstash '+r.status+' '+(j.error||''));return j.result}
let loaded=!BLOB&&!UP;                           // đã tải xong dữ liệu cũ chưa (không có BLOB thì coi như xong)
try{apply(JSON.parse(fs.readFileSync(FILE,'utf8')));if(BLOB||UP)loaded=false}catch(e){}
function rebuildTop(){for(const k in DB)if(DB[k]&&!DB[k].ad)updateTop(Object.assign({k,at:DB[k].t||Date.now()},DB[k]))}
async function loadRemote(){
  if(UP){try{const v=await upCmd(['GET',UP_KEY]);if(v)apply(JSON.parse(v));loaded=true;rebuildTop();dirty=true;console.log('[upstash] Đã tải',Object.keys(DB).length,'người chơi')}catch(e){console.log('[upstash] Không tải được:',e.message)}return}
  if(!BLOB||typeof fetch!=='function'){loaded=true;rebuildTop();return}
  try{const r=await fetch(API+'/'+BLOB,{headers:H});if(r.ok){apply(await r.json());loaded=true;rebuildTop();dirty=true;console.log('Đã tải',Object.keys(DB).length,'người chơi')}else console.log('Tải dữ liệu lỗi',r.status)}
  catch(e){console.log('Không tải được dữ liệu:',e.message)}
}
async function saveRemote(){
  const body=JSON.stringify({P:DB,T:TOP,B:BLOB});
  try{fs.writeFileSync(FILE,body)}catch(e){}
  if(typeof fetch!=='function')return;
  if(UP){if(!loaded){dirty=true;return}try{await upCmd(['SET',UP_KEY,body]);console.log('[upstash] Đã lưu',Object.keys(DB).length,'người chơi')}catch(e){console.log('[upstash] Lưu lỗi:',e.message);dirty=true}return}
  if(BLOB&&!loaded){dirty=true;return}      // chưa tải được dữ liệu cũ -> KHÔNG ghi đè lên bản lưu trên mạng
  try{
    if(!BLOB){
      const r=await fetch(API,{method:'POST',headers:H,body});
      const loc=r.headers.get('location')||r.headers.get('Location')||'';
      let txt='';try{txt=await r.text()}catch(e){}
      console.log('[jsonblob] tạo mới: HTTP',r.status,'| location =',loc||'(trống)');
      BLOB=loc.split('/').pop().trim();
      if(!BLOB){const m=txt.match(/jsonBlob\/([0-9a-f-]{8,})/i)||txt.match(/"id"\s*:\s*"([^"]+)"/);if(m)BLOB=m[1]}
      if(!BLOB)console.log('[jsonblob] KHÔNG lấy được id. Phản hồi:',txt.slice(0,200));
      if(BLOB){loaded=true;try{fs.writeFileSync(FILE,JSON.stringify({P:DB,T:TOP,B:BLOB}))}catch(e){}console.log('>>> BLOB_ID =',BLOB,'  <<< BẮT BUỘC đặt biến môi trường BLOB_ID này trên Render, nếu không bảng xếp hạng sẽ reset mỗi lần server khởi động lại')}
    }else await fetch(API+'/'+BLOB,{method:'PUT',headers:H,body});
  }catch(e){console.log('Không lưu được dữ liệu:',e.message,e.cause?(e.cause.code||e.cause.message):'')}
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
    const cand=Object.assign({},rec,{at:old?old.at:(rec.at||Date.now())});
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
      const nw={k,n:String(o.nm||k).slice(0,20),g:num(o.g,0,1e9),c:num(o.c,0,1e7),l:num(o.l,1,9999),
        r:(Array.isArray(o.r)?o.r:[]).slice(0,10).map(x=>String(x).slice(0,30))};
      const rec=mergeRec(old.g!==undefined?Object.assign({k},old):null,nw);rec.k=k;rec.n=nw.n;   // kỉ lục không bao giờ bị giảm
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
  if(!loaded)loadRemote();
  if(dirty){dirty=false;saveRemote()}
},20000);
async function bye(){try{dirty=false;await saveRemote()}catch(e){}process.exit(0)}
process.on('SIGTERM',bye);process.on('SIGINT',bye);
if(!BLOB&&!UP)console.log('CẢNH BÁO: chưa có UPSTASH_REDIS_REST_URL/TOKEN (jsonblob đang bị chặn 403) -> dữ liệu mất khi khởi động lại. [cũ: chưa có BLOB_ID -> dữ liệu chỉ lưu tạm, sẽ mất khi server khởi động lại. Lần lưu đầu sẽ in ra BLOB_ID, hãy đặt nó vào biến môi trường.');
rebuildTop();
loadRemote().then(()=>{console.log('Server online cổng',PORT,UP?'| lưu trên Upstash':'| KHÔNG có Upstash');if(UP)saveRemote()});
