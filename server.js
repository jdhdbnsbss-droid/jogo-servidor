const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 8080;
const wss = new WebSocketServer({ port: PORT });
const rooms = new Map();
let nextId = 1;
function send(ws, obj){
if(ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
}
function broadcast(room, obj, exceptId){
const r = rooms.get(room);
if(!r) return;
for(const [id, client] of r.clients){
if(id === exceptId) continue;
send(client, obj);
}
}
wss.on('connection', (ws) => {
const id = 'p' + (nextId++);
let joinedRoom = null;
ws.on('message', (raw) => {
let msg;
try { msg = JSON.parse(raw); } catch(e){ return; }
if(msg.type === 'join'){
const room = String(msg.room || 'default').toUpperCase();
joinedRoom = room;
if(!rooms.has(room)) rooms.set(room, { hostId: id, clients: new Map() });
const r = rooms.get(room);
r.clients.set(id, ws);
const isHost = r.hostId === id;
send(ws, { type: 'welcome', id, isHost });
broadcast(room, { type: 'players', players: {} }, id);
return;
}
if(!joinedRoom) return;
const r = rooms.get(joinedRoom);
if(!r) return;
if(msg.type === 'state' || msg.type === 'start'){
broadcast(joinedRoom, msg, id);
} else if(msg.type === 'input'){
const hostWs = r.clients.get(r.hostId);
if(hostWs) send(hostWs, msg);
} else if(msg.type === 'players'){
broadcast(joinedRoom, msg, id);
}
});
ws.on('close', () => {
if(!joinedRoom) return;
const r = rooms.get(joinedRoom);
if(!r) return;
r.clients.delete(id);
if(r.clients.size === 0){
rooms.delete(joinedRoom);
return;
}
if(r.hostId === id){
const [newHostId, newHostWs] = r.clients.entries().next().value;
r.hostId = newHostId;
broadcast(joinedRoom, { type: 'host', id: newHostId });
}
});
});
console.log('Servidor de sala rodando na porta ' + PORT);
