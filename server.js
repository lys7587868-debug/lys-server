const {WebSocketServer}=require('ws');
const port=process.env.PORT||8080;
const wss=new WebSocketServer({port,maxPayload:2048});
wss.on('connection',ws=>ws.on('message',d=>{for(const c of wss.clients)if(c!==ws&&c.readyState===1)c.send(d.toString())}));
console.log('Server online cổng',port);
