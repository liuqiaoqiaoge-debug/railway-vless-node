const http=require('http'),net=require('net'),crypto=require('crypto');
const {WebSocketServer}=require('ws');
const PORT=process.env.PORT||8080;
const UUID=(process.env.UUID||'').toLowerCase();
const uuidBytes=UUID?Buffer.from(UUID.replace(/-/g,''),'hex'):null;
function nodes(){
  const raw=process.env.NODES||'';
  return raw.split(',').map(s=>s.trim()).filter(Boolean).map(s=>{const i=s.indexOf('|');return i<0?{name:s,host:s}:{name:s.slice(0,i),host:s.slice(i+1)};});
}
const server=http.createServer((req,res)=>{
  const u=new URL(req.url,'http://x');
  if(u.pathname==='/'){res.writeHead(200,{'content-type':'text/plain'});return res.end('ok');}
  if(u.pathname==='/sub'){
    if(!UUID||!nodes().length){res.writeHead(503,{'content-type':'text/plain'});return res.end('not configured: set UUID and NODES');}
    const lines=nodes().map(n=>`vless://${UUID}@${n.host}:443?encryption=none&security=tls&type=ws&host=${n.host}&path=%2Fws#${encodeURIComponent(n.name)}`);
    res.writeHead(200,{'content-type':'text/plain'});return res.end(Buffer.from(lines.join('\n')).toString('base64'));
  }
  res.writeHead(404);res.end('not found');
});
const wss=new WebSocketServer({noServer:true});
server.on('upgrade',(req,socket,head)=>{
  if(new URL(req.url,'http://x').pathname!=='/ws')return socket.destroy();
  wss.handleUpgrade(req,socket,head,ws=>wss.emit('connection',ws,req));
});
wss.on('connection',ws=>{
  let remote=null,buf=Buffer.alloc(0),done=false;
  ws.on('message',data=>{
    if(done){if(remote&&remote.writable)remote.write(data);return;}
    buf=Buffer.concat([buf,Buffer.from(data)]);
    try{
      if(buf.length<18)return;
      const version=buf[0];
      if(uuidBytes&&!buf.subarray(1,17).equals(uuidBytes))return ws.close();
      let off=17; const addon=buf[off++]; off+=addon;
      if(buf.length<off+4)return;
      const cmd=buf[off++]; if(cmd!==1)return ws.close();
      const port=buf.readUInt16BE(off);off+=2;
      const type=buf[off++];let host='';
      if(type===1){if(buf.length<off+4)return;host=[...buf.subarray(off,off+4)].join('.');off+=4;}
      else if(type===2){const len=buf[off++];if(buf.length<off+len)return;host=buf.subarray(off,off+len).toString();off+=len;}
      else if(type===3){if(buf.length<off+16)return;const p=[];for(let i=0;i<16;i+=2)p.push(buf.readUInt16BE(off+i).toString(16));host=p.join(':');off+=16;}
      else return ws.close();
      done=true;const payload=buf.subarray(off);
      remote=net.connect(port,host,()=>{ws.send(Buffer.from([version,0]));if(payload.length)remote.write(payload);});
      remote.on('data',d=>{if(ws.readyState===1)ws.send(d);});
      remote.on('error',()=>ws.close());remote.on('close',()=>ws.close());
    }catch(e){ws.close();}
  });
  ws.on('close',()=>{if(remote)remote.destroy();});
});
server.listen(PORT,()=>console.log('listening',PORT));
