import http from 'node:http';
import net from 'node:net';
import tls from 'node:tls';
import { randomBytes } from 'node:crypto';
import { readFileSync } from 'node:fs';

const PORT = Number(process.env.PORT || 3000);
const HOST = process.env.HOST || '127.0.0.1';
const TOPIC = process.env.MQTT_TOPIC || 'spotflow/ceres/demo-iot/estacionamento';
const DEMO = process.argv.includes('--demo');
const BROKER = new URL(process.env.MQTT_URL || 'mqtt://broker.hivemq.com:1883');
const TOTAL = 3;
const STALE_MS = 15000;
const KEEPALIVE = 20;
const MAX_PACKET = 65536;
const MAX_CLIENTS = 100;
const html = readFileSync(new URL('./public/index.html', import.meta.url));
if (!Number.isInteger(PORT) || PORT < 1 || PORT > 65535) throw new Error('PORT invalida');
if (!['mqtt:', 'mqtts:'].includes(BROKER.protocol)) throw new Error('MQTT_URL deve usar mqtt:// ou mqtts://');
if (!TOPIC || /[+#\0]/.test(TOPIC) || Buffer.byteLength(TOPIC) > 1024) throw new Error('MQTT_TOPIC invalido');

// O estado permanece desconhecido ate receber telemetria valida.
let latest = null;
let brokerStatus = DEMO ? 'demo' : 'connecting';
let invalidMessages = 0;
let stopped = false;
const clients = new Set();
const snapshot = () => ({
  mode: DEMO ? 'demo' : 'live', brokerStatus, topic: TOPIC,
  stale: !latest || Date.now() - Date.parse(latest.receivedAt) > STALE_MS,
  invalidMessages, data: latest
});
function sendEvent(res, value) {
  if (res.destroyed || res.writableEnded) return;
  // Nao acumular dados para clientes lentos.
  if (res.writableLength > 65536) { res.destroy(); return; }
  res.write(`event: state\ndata: ${JSON.stringify(value)}\n\n`);
}
function broadcast() { const value = snapshot(); for (const res of clients) sendEvent(res, value); }
function setStatus(value) { if (brokerStatus !== value) { brokerStatus = value; broadcast(); } }
function acceptTelemetry(raw) {
  try {
    const p = JSON.parse(raw);
    if (!p || p.projeto !== 'SpotFlow' || p.total !== TOTAL || !Array.isArray(p.vagas) || p.vagas.length !== TOTAL) throw new Error('schema');
    const ids = new Set();
    const vagas = p.vagas.map(v => {
      if (!v || !Number.isInteger(v.id) || v.id < 1 || v.id > TOTAL || ids.has(v.id)) throw new Error('id');
      ids.add(v.id);
      if (!['livre','ocupada','indisponivel'].includes(v.status)) throw new Error('status');
      if (v.status === 'indisponivel') { if (v.distancia !== null) throw new Error('distancia'); }
      else if (!Number.isFinite(v.distancia) || v.distancia < 0 || v.distancia > 600 || (v.distancia < 100 && v.status !== 'ocupada') || (v.distancia > 100 && v.status !== 'livre')) throw new Error('distancia/status');
      return { id: v.id, status: v.status, distancia: v.distancia };
    }).sort((a,b) => a.id-b.id);
    const livres = vagas.filter(v => v.status === 'livre').length;
    const ocupadas = vagas.filter(v => v.status === 'ocupada').length;
    const indisponiveis = TOTAL - livres - ocupadas;
    const ocupacao = Math.round(ocupadas / TOTAL * 100);
    if (p.livres !== livres || p.ocupadas !== ocupadas || p.indisponiveis !== indisponiveis || p.ocupacao !== ocupacao) throw new Error('contadores');
    latest = { total: TOTAL, livres, ocupadas, indisponiveis, ocupacao, vagas, receivedAt: new Date().toISOString() };
    broadcast();
  } catch { invalidMessages++; if (invalidMessages === 1 || invalidMessages % 100 === 0) console.warn(`Telemetria rejeitada: ${invalidMessages}`); }
}

// Cliente MQTT 3.1.1 minimo: CONNECT, SUBSCRIBE QoS 0, PUBLISH QoS 0,
// PINGREQ/PINGRESP e reconexao. Sem dependencias externas.
function mqttString(value) { const b = Buffer.from(value); const n = Buffer.alloc(2); n.writeUInt16BE(b.length); return Buffer.concat([n,b]); }
function packet(header, body = Buffer.alloc(0)) {
  let n = body.length; const len = [];
  do { let digit = n % 128; n = Math.floor(n/128); if (n) digit |= 128; len.push(digit); } while(n);
  return Buffer.concat([Buffer.from([header,...len]),body]);
}
const clientId = `spotflow-${randomBytes(6).toString('hex')}`;
let socket, retryTimer, pingTimer, deadlineTimer, reconnectDelay = 1000;
function connectBroker() {
  if (stopped || DEMO) return;
  setStatus('connecting');
  const secure = BROKER.protocol === 'mqtts:';
  const options = { host: BROKER.hostname, port: Number(BROKER.port || (secure ? 8883 : 1883)) };
  const s = secure ? tls.connect({ ...options, servername: net.isIP(options.host) ? undefined : options.host, rejectUnauthorized: true }) : net.createConnection(options);
  socket = s;
  let buffer = Buffer.alloc(0), phase = 'connect', awaitingPing = false;
  s.setNoDelay(true);
  function fail(reason) { if (!s.destroyed) { console.warn(`MQTT: ${reason}`); s.destroy(); } }
  function write(b) { if (!s.destroyed) s.write(b); }
  deadlineTimer = setTimeout(() => fail('timeout de conexao'), 10000);
  s.once(secure ? 'secureConnect' : 'connect', () => {
    const username = process.env.MQTT_USERNAME || '';
    const password = process.env.MQTT_PASSWORD || '';
    if (password && !username) return fail('MQTT_PASSWORD requer MQTT_USERNAME');
    if (Buffer.byteLength(username) > 65535 || Buffer.byteLength(password) > 65535) return fail('credenciais muito longas');
    const flags = 0x02 | (username ? 0x80 : 0) | (password ? 0x40 : 0);
    const body = [mqttString('MQTT'), Buffer.from([4,flags,0,KEEPALIVE]), mqttString(clientId)];
    if (username) body.push(mqttString(username));
    if (password) body.push(mqttString(password));
    write(packet(0x10,Buffer.concat(body)));
  });
  function handle(header, body) {
    const type = header >> 4;
    if (type === 2) {
      if (phase !== 'connect' || header !== 0x20 || body.length !== 2 || body[0] !== 0 || body[1] !== 0) return fail('CONNACK recusado/invalido');
      phase = 'subscribe';
      write(packet(0x82,Buffer.concat([Buffer.from([0,1]),mqttString(TOPIC),Buffer.from([0])])));
    } else if (type === 9) {
      if (phase !== 'subscribe' || header !== 0x90 || body.length !== 3 || body[0] !== 0 || body[1] !== 1 || body[2] !== 0) return fail('SUBACK recusado/invalido');
      phase = 'ready'; reconnectDelay = 1000; clearTimeout(deadlineTimer); setStatus('connected');
      console.log(`MQTT inscrito em ${TOPIC}`);
      pingTimer = setInterval(() => { if (awaitingPing) return fail('PINGRESP ausente'); awaitingPing = true; write(packet(0xc0)); }, KEEPALIVE*500);
    } else if (type === 3) {
      if (!['subscribe','ready'].includes(phase) || ((header >> 1)&3) !== 0 || body.length < 2) return fail('PUBLISH invalido');
      const size = body.readUInt16BE(0);
      if (!size || size+2 > body.length) return fail('topico invalido');
      // Dados retidos podem ser antigos; o firmware publica periodicamente sem retain.
      if (!(header & 1) && body.toString('utf8',2,2+size) === TOPIC) acceptTelemetry(body.toString('utf8',2+size));
    } else if (type === 13) {
      if (header !== 0xd0 || body.length !== 0) return fail('PINGRESP invalido');
      awaitingPing = false;
    } else { fail('pacote MQTT inesperado'); }
  }
  s.on('data', chunk => {
    buffer = Buffer.concat([buffer,chunk]);
    while (buffer.length >= 2 && !s.destroyed) {
      let len=0, factor=1, pos=1, done=false;
      for (; pos<buffer.length && pos<=4; pos++) { const b=buffer[pos]; len+=(b&127)*factor; if (!(b&128)) { pos++; done=true; break; } factor*=128; }
      if (!done) { if (pos>4) fail('remaining length invalido'); return; }
      if (len>MAX_PACKET) return fail('pacote excede limite');
      if (buffer.length < pos+len) return;
      const header=buffer[0], body=buffer.subarray(pos,pos+len);
      buffer=buffer.subarray(pos+len);
      handle(header,body);
    }
  });
  s.on('error', error => console.warn(`MQTT: ${error.code || error.message}`));
  s.once('close', () => {
    clearTimeout(deadlineTimer); clearInterval(pingTimer);
    if (stopped) return;
    setStatus('disconnected');
    retryTimer = setTimeout(connectBroker, reconnectDelay + Math.floor(Math.random()*500));
    reconnectDelay = Math.min(reconnectDelay*2,30000);
  });
}

const server = http.createServer((req,res) => {
  res.setHeader('X-Content-Type-Options','nosniff');
  res.setHeader('Referrer-Policy','no-referrer');
  res.setHeader('X-Frame-Options','DENY');
  res.setHeader('Content-Security-Policy',"default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'; form-action 'none'");
  res.setHeader('Cache-Control','no-store');
  const path = (req.url || '/').split('?')[0];
  if (req.method !== 'GET') { res.writeHead(405, {Allow:'GET'}); return res.end(); }
  if (path === '/' || path === '/index.html') { res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'}); return res.end(html); }
  if (path === '/api/status' || path === '/health') {
    res.writeHead(200,{'Content-Type':'application/json; charset=utf-8'});
    return res.end(JSON.stringify(path === '/health' ? { ok:true, mode:DEMO?'demo':'live', brokerStatus, stale:snapshot().stale } : snapshot()));
  }
  if (path === '/events') {
    if (clients.size >= MAX_CLIENTS) { res.writeHead(503); return res.end('Limite de conexoes'); }
    res.writeHead(200,{'Content-Type':'text/event-stream; charset=utf-8','Connection':'keep-alive','X-Accel-Buffering':'no'});
    res.flushHeaders(); clients.add(res); res.write('retry: 3000\n\n'); sendEvent(res,snapshot());
    res.on('close',()=>clients.delete(res)); return;
  }
  res.writeHead(404,{'Content-Type':'text/plain; charset=utf-8'}); res.end('Nao encontrado');
});
server.headersTimeout=10000;
server.requestTimeout=15000;
server.on('error',error=>{ console.error(error.message); process.exitCode=1; shutdown(); });
const heartbeat = setInterval(broadcast,5000);
let demoTimer;
if (DEMO) {
  let tick=0;
  const patterns=[[200,50,200],[200,50,45],[45,200,200],[200,200,200],[45,55,65],[null,200,50]];
  const generate = () => {
    const vagas=patterns[tick++%patterns.length].map((distancia,i)=>({id:i+1,distancia,status:distancia===null?'indisponivel':distancia<=100?'ocupada':'livre'}));
    const livres=vagas.filter(v=>v.status==='livre').length, ocupadas=vagas.filter(v=>v.status==='ocupada').length;
    acceptTelemetry(JSON.stringify({projeto:'SpotFlow',total:TOTAL,vagas,livres,ocupadas,indisponiveis:TOTAL-livres-ocupadas,ocupacao:Math.round(ocupadas/TOTAL*100)}));
  };
  generate(); demoTimer=setInterval(generate,4000);
} else connectBroker();
server.listen(PORT,HOST,()=>console.log(`SpotFlow (${DEMO?'DEMONSTRACAO':'MQTT real'}) http://${HOST}:${PORT}`));
function shutdown() {
  if(stopped) return; stopped=true;
  clearInterval(heartbeat); clearInterval(demoTimer); clearInterval(pingTimer); clearTimeout(deadlineTimer); clearTimeout(retryTimer);
  if(socket && !socket.destroyed) socket.destroy();
  for(const res of clients) res.end(); clients.clear(); server.close();
}
process.on('SIGINT',shutdown); process.on('SIGTERM',shutdown);
