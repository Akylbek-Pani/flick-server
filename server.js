// Сервер Flick без зависимостей: отдаёт игру и пересылает данные между игроками
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const ghosts=new Map(),clients=new Set(),rooms=new Map(),dirty=new Set();let nextId=1;
const server=http.createServer((q,r)=>{if(q.url.split('?')[0]!=='/'){r.writeHead(404);return r.end()}
  r.writeHead(200,{'content-type':'text/html; charset=utf-8'});fs.createReadStream(path.join(__dirname,'index.html')).pipe(r)});
function frame(data,op=1){const b=Buffer.from(data),n=b.length;let h;
  if(n<126)h=Buffer.from([128|op,n]);else if(n<65536){h=Buffer.from([128|op,126,n>>8,n&255])}else{h=Buffer.alloc(10);h[0]=128|op;h[1]=127;h.writeBigUInt64BE(BigInt(n),2)}
  return Buffer.concat([h,b])}
const send=(c,o)=>{if(c.sock.writable&&c.sock.writableLength<1e6)c.sock.write(frame(JSON.stringify(o)))};
const count=name=>[...clients].filter(c=>c.room===name).length;
const list=()=>[...rooms].map(([name,pass])=>({name,locked:!!pass,count:count(name)}));
const sendList=()=>{const l=list();for(const c of clients)send(c,{t:'rooms',list:l})};
function move(c,name){const old=c.room;c.room=name;dirty.add(name);if(old!==null){dirty.add(old);if(old&&!count(old))rooms.delete(old)}}
function handle(c,m){
  if(m.t==='ping')return send(c,{t:'pong',ts:m.ts});
  if(m.t==='hi'){c.uid=String(m.uid).slice(0,16);c.id='p'+c.uid;ghosts.delete(c.id);for(const o of clients)if(o!==c&&o.uid===c.uid){clients.delete(o);dirty.add(o.room);o.sock.destroy()}return}
  if(m.t==='p'&&m.d&&typeof m.d==='object'){const p={...c.p};for(const k in m.d){if(m.d[k]===null)delete p[k];else p[k]=m.d[k]}
    if(JSON.stringify(p).length<3000){c.p=p;dirty.add(c.room)}}
  if(m.t==='join'){let name=String(m.room||'').slice(0,24);const pass=String(m.pass||'').slice(0,24),err=e=>send(c,{t:'err',n:m.n,e});
    if(name&&m.rejoin){if(!rooms.has(name))rooms.set(name,pass);else if(rooms.get(name)!==pass)return err('Неверный пароль')}
    else if(name&&m.create){const base=name;for(let i=2;rooms.has(name);i++)name=base+' '+i;if(rooms.size>=50)return err('Слишком много комнат');rooms.set(name,pass)}
    else if(name){if(!rooms.has(name))return err('Комнаты уже нет');if(rooms.get(name)!==pass)return err('Неверный пароль');if(count(name)>=10)return err('Комната заполнена')}
    move(c,name);send(c,{t:'joined',n:m.n,room:name});sendList()}}
server.on('upgrade',(req,sock)=>{const key=req.headers['sec-websocket-key'];if(!key||clients.size>=200)return sock.destroy();
  const accept=crypto.createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+accept+'\r\n\r\n');
  const c={id:'u'+nextId++,sock,room:null,p:{},seen:Date.now()};clients.add(c);move(c,'');send(c,{t:'rooms',list:list()});
  let buf=Buffer.alloc(0);
  const drop=()=>{if(!clients.delete(c))return;if(c.uid)ghosts.set(c.id,{room:c.room,p:c.p,until:Date.now()+10000});dirty.add(c.room);if(c.room&&!count(c.room))rooms.delete(c.room);sendList();sock.destroy()};
  sock.on('data',d=>{buf=Buffer.concat([buf,d]);c.seen=Date.now();
    while(buf.length>=2){const op=buf[0]&15;let n=buf[1]&127,o=2;if(n===126){if(buf.length<4)return;n=buf.readUInt16BE(2);o=4}
      if(n>8000||n===127||!(buf[1]&128))return drop();if(buf.length<o+4+n)return;
      const mask=buf.subarray(o,o+4),body=Buffer.from(buf.subarray(o+4,o+4+n));for(let i=0;i<n;i++)body[i]^=mask[i&3];buf=buf.subarray(o+4+n);
      if(op===8)return drop();if(op===9)sock.write(frame(body,10));
      if(op===1){try{handle(c,JSON.parse(body))}catch(e){}}}});
  sock.on('close',drop);sock.on('error',drop)});
setInterval(()=>{for(const [id,g] of ghosts)if(Date.now()>g.until){ghosts.delete(id);dirty.add(g.room)}},1000);
setInterval(()=>{for(const name of dirty){const m=[...clients].filter(c=>c.room===name),peers=m.map(c=>({id:c.id,p:c.p}));for(const [id,g] of ghosts)if(g.room===name)peers.push({id,p:g.p});for(const c of m)if(c.sock.writableLength<64000)send(c,{t:'peers',you:c.id,peers})}dirty.clear()},50);
setInterval(()=>{for(const c of clients){if(Date.now()-c.seen>60000)c.sock.destroy();else c.sock.write(frame('',9))}},20000);
server.listen(process.env.PORT||3000,()=>console.log('Flick server on',process.env.PORT||3000));
