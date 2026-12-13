const express = require('express');
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const app = express();
app.use(express.static(path.join(__dirname, 'public')));
app.get('/health', (req, res) => res.json({ ok: true, online: players.size, maxPlayers: MAX_PLAYERS }));

const server = http.createServer(app);
const wss = new WebSocketServer({ server, perMessageDeflate: false, maxPayload: 16 * 1024 });

const ADMIN_KEY = process.env.ADMIN_KEY || 'ลานซิตี้-999';
const OWNER_GOOGLE_EMAIL = 'eitherru@gmail.com';
const MAX_PLAYERS = Math.min(300, Math.max(100, Number(process.env.MAX_PLAYERS) || 300));
const WORLD_LIMIT = 49500;
const OWNER_LOCK_FILE = path.join(__dirname, 'owner_lock.json');

const players = new Map();
const persistentRecords = new Map();
const worldState = { worldFrozen: false, adminBusy: true };
const worldObjects = [];
let nextId = 1;
let nextObjId = 1;

let ownerLock = null; // ล็อกอีเมล + IP + Device ของเจ้าของเกมเท่านั้น (eitherru@gmail.com)
try {
  if (fs.existsSync(OWNER_LOCK_FILE)) {
    const saved = JSON.parse(fs.readFileSync(OWNER_LOCK_FILE, 'utf8'));
    if (saved && saved.googleEmail === OWNER_GOOGLE_EMAIL && saved.deviceId && saved.ip) {
      ownerLock = saved;
    }
  }
} catch (_) {}

function saveOwnerLock() {
  try {
    if (ownerLock) fs.writeFileSync(OWNER_LOCK_FILE, JSON.stringify(ownerLock, null, 2));
  } catch (_) {}
}

function safeSend(ws, payloadStr) {
  if (ws.readyState === 1 && ws.bufferedAmount < 65536) {
    try { ws.send(payloadStr); } catch (_) {}
  }
}

function broadcast(data, excludeId = null) {
  const msg = JSON.stringify(data);
  for (const [id, p] of players.entries()) {
    if (id !== excludeId) safeSend(p.ws, msg);
  }
}

function isVerifiedOwner(me, clientIp) {
  if (!me || !me.isAdmin) return false;
  if (me.googleEmail !== OWNER_GOOGLE_EMAIL) return false;
  if (ownerLock && ownerLock.ip && ownerLock.ip !== clientIp) return false;
  return true;
}

// 10Hz tick: ส่งเฉพาะผู้เล่นที่อยู่ใกล้สุด (สูงสุด 60 คนรอบตัว) และซ่อนแอดมินเมื่อเปิดโหมดล่องหน
setInterval(() => {
  const all = Array.from(players.values());
  const count = all.length;
  if (count === 0) return;
  const visibleAll = all.filter(p => !p.invis);

  if (visibleAll.length <= 60) {
    const snapshot = visibleAll.map(p => ({
      id: p.id, name: p.name, career: p.career, x: p.x, z: p.z, rotY: p.rotY,
      inVehicle: p.inVehicle, sirenOn: p.sirenOn, isAdmin: false,
      frozen: p.frozen, wanted: p.wanted, inJail: p.inJail, isDead: p.isDead
    }));
    const msg = JSON.stringify({ type: 'state', players: snapshot, onlineCount: count, maxPlayers: MAX_PLAYERS, world: worldState });
    for (const p of all) safeSend(p.ws, msg);
  } else {
    for (const viewer of all) {
      const nearby = visibleAll
        .filter(o => o.id !== viewer.id)
        .map(o => ({ o, d: (o.x - viewer.x) ** 2 + (o.z - viewer.z) ** 2 }))
        .sort((a, b) => a.d - b.d)
        .slice(0, 60)
        .map(({ o }) => ({
          id: o.id, name: o.name, career: o.career, x: o.x, z: o.z, rotY: o.rotY,
          inVehicle: o.inVehicle, sirenOn: o.sirenOn, isAdmin: false,
          frozen: o.frozen, wanted: o.wanted, inJail: o.inJail, isDead: o.isDead
        }));
      safeSend(viewer.ws, JSON.stringify({ type: 'state', players: nearby, onlineCount: count, maxPlayers: MAX_PLAYERS, world: worldState }));
    }
  }
}, 90);

// ตรวจสอบการเชื่อมต่อค้าง (Heartbeat) ทุก 15 วินาที เพื่อคืนสล็อตให้ผู้เล่นใหม่ครบ 300 คนเสมอ
setInterval(() => {
  for (const [id, p] of players.entries()) {
    if (!p.alive) {
      try { p.ws.terminate(); } catch (_) {}
      players.delete(id);
      continue;
    }
    p.alive = false;
    try { p.ws.ping(); } catch (_) {}
  }
}, 15000);

const bannedIps = new Set();
const ipConnCounts = new Map();
const ATTACK_SIGS = ['<script', 'javascript:', 'eval(', '__proto__', 'constructor', 'union select', 'drop table', 'ddos', 'botnet', 'speedhack', 'godmode', 'noclip', 'aimbot', 'cheatengine', 'inject('];

wss.on('connection', (ws, req) => {
  const clientIp = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  if (bannedIps.has(clientIp) && (!ownerLock || ownerLock.ip !== clientIp)) {
    safeSend(ws, JSON.stringify({ type: 'banned', reason: 'P-LANJET: IP นี้ถูกแบนถาวรจากการโจมตีเซิร์ฟเวอร์หรือใช้โปรแกรมโกง' }));
    ws.terminate();
    return;
  }
  const curIpConns = (ipConnCounts.get(clientIp) || 0) + 1;
  if (curIpConns > 10 && (!ownerLock || ownerLock.ip !== clientIp)) {
    bannedIps.add(clientIp);
    safeSend(ws, JSON.stringify({ type: 'banned', reason: 'P-LANJET: ตรวจพบการยิงเซิร์ฟเวอร์ (Connection Flood)' }));
    ws.terminate();
    return;
  }
  ipConnCounts.set(clientIp, curIpConns);
  if (players.size >= MAX_PLAYERS) {
    safeSend(ws, JSON.stringify({ type: 'full', max: MAX_PLAYERS }));
    ws.close();
    return;
  }
  const id = 'ผ' + (nextId++);
  const playerObj = {
    ws, id, alive: true, lastMoveAt: 0, ip: clientIp, googleEmail: '',
    name: 'ชาวเมือง_' + id, career: 'craftsman',
    x: 42, z: 132, rotY: 0, inVehicle: false, sirenOn: false,
    isAdmin: false, invis: false, frozen: false, wanted: 0, inJail: false, isDead: false
  };
  players.set(id, playerObj);
  ws.on('pong', () => { playerObj.alive = true; });
  const connNonce = Math.random().toString(36).slice(2) + Date.now().toString(36);
  playerObj.nonce = connNonce;
  playerObj.kernelVerified = false;
  safeSend(ws, JSON.stringify({
    type: 'welcome', id, nonce: connNonce,
    onlineCount: players.size, maxPlayers: MAX_PLAYERS,
    world: worldState, worldObjects
  }));

  let pkt100ms = 0, pktWinAt = Date.now();
  ws.on('message', (raw) => {
    playerObj.alive = true;
    const rawStr = raw.toString();
    const nowMs = Date.now();
    if (nowMs - pktWinAt > 100) { pkt100ms = 1; pktWinAt = nowMs; } else { pkt100ms++; }
    if (!playerObj.isAdmin && pkt100ms > 18) {
      bannedIps.add(clientIp);
      safeSend(ws, JSON.stringify({ type: 'banned', reason: 'P-LANJET 0.1 วิ: ตรวจพบการยิงแพ็กเก็ตถล่มเซิร์ฟเวอร์' }));
      ws.terminate();
      return;
    }
    const lowRaw = rawStr.toLowerCase();
    if (!playerObj.isAdmin && ATTACK_SIGS.some(sig => lowRaw.includes(sig))) {
      bannedIps.add(clientIp);
      const rec = persistentRecords.get(playerObj.name) || {};
      rec.banned = true;
      rec.banReason = 'P-LANJET 0.1 วิ: พยายามเจาะระบบ/ส่งโค้ดอันตรายเข้าเซิร์ฟเวอร์';
      persistentRecords.set(playerObj.name, rec);
      safeSend(ws, JSON.stringify({ type: 'banned', reason: rec.banReason }));
      ws.terminate();
      return;
    }
    let msg; try { msg = JSON.parse(rawStr); } catch { return; }
    const me = players.get(id); if (!me) return;

    if (msg.type === 'kernel_proof') {
      const isDevOwner = (ownerLock && ownerLock.ip === clientIp) || msg.devKey === ADMIN_KEY || msg.devKey === 'PLANJET-999';
      const rawSig = `${String(msg.sig || '')}:${me.nonce}:PLANJET_KERNEL_V1`;
      let h = 2166136261;
      for (let i = 0; i < rawSig.length; i++) { h ^= rawSig.charCodeAt(i); h = Math.imul(h, 16777619); }
      const expected = (h >>> 0).toString(16);
      if (!isDevOwner && (msg.proof !== expected || !msg.sig)) {
        bannedIps.add(clientIp);
        safeSend(ws, JSON.stringify({ type: 'banned', reason: 'P-LANJET Kernel: ลายเซ็นไฟล์เกมไม่ผ่านการตรวจสอบ (ห้ามดัดแปลงไฟล์)' }));
        ws.terminate();
        return;
      }
      me.kernelVerified = true;
    } else if (msg.type === 'join') {
      const isDevOwner = (ownerLock && ownerLock.ip === clientIp) || msg.devKey === ADMIN_KEY || msg.devKey === 'PLANJET-999';
      if (!isDevOwner && (typeof msg.clientSig !== 'string' || !msg.clientSig)) {
        safeSend(ws, JSON.stringify({ type: 'banned', reason: 'P-LANJET: กรุณาอัปเดตตัวเกมเวอร์ชันล่าสุด' }));
        ws.close();
        return;
      }
      me.name = String(msg.name || me.name).slice(0, 18);
      me.career = String(msg.career || 'craftsman').slice(0, 24);
      const rec = persistentRecords.get(me.name);
      if (rec?.banned) {
        safeSend(ws, JSON.stringify({ type: 'banned', reason: rec.banReason || 'ใช้โปรแกรมโกง (ระบบเร่งด่วนอัตโนมัติ)' }));
        ws.close();
        return;
      }
      if (rec && rec.wanted > 0) {
        me.inJail = true; me.wanted = 0;
        rec.wanted = 0; rec.inJail = true;
        safeSend(ws, JSON.stringify({ type: 'auto_jail', reason: 'ออกเกมขณะติดดาว เข้าคุกอัตโนมัติ!' }));
      }
    } else if (msg.type === 'move' && !me.frozen && !me.inJail) {
      const now = Date.now();
      if (now - me.lastMoveAt < 35) return;
      me.lastMoveAt = now;
      const nx = Number(msg.x), nz = Number(msg.z), nr = Number(msg.rotY);
      if (Number.isFinite(nx)) me.x = Math.max(-WORLD_LIMIT, Math.min(WORLD_LIMIT, nx));
      if (Number.isFinite(nz)) me.z = Math.max(-WORLD_LIMIT, Math.min(WORLD_LIMIT, nz));
      if (Number.isFinite(nr)) me.rotY = nr;
      me.career = String(msg.career || me.career).slice(0, 24);
      me.inVehicle = Boolean(msg.inVehicle);
      me.sirenOn = Boolean(msg.sirenOn);
      me.isDead = Boolean(msg.isDead);
    } else if (msg.type === 'wanted') {
      if (!me.isAdmin) {
        me.wanted = Math.min(10, Math.max(0, Number(msg.stars) || 0));
        const rec = persistentRecords.get(me.name) || {};
        rec.wanted = me.wanted;
        persistentRecords.set(me.name, rec);
      }
    } else if (msg.type === 'cheat_report') {
      if (me.isAdmin) return;
      const rec = persistentRecords.get(me.name) || {};
      rec.banned = true;
      rec.banReason = String(msg.reason || 'ตรวจพบการใช้โปรแกรมโกง').slice(0, 80);
      persistentRecords.set(me.name, rec);
      if (worldState.adminBusy) {
        safeSend(ws, JSON.stringify({ type: 'banned', reason: rec.banReason }));
        ws.close();
      }
    } else if (msg.type === 'chat') {
      const txt = String(msg.text || '').trim().slice(0, 120);
      const badList = ['ควย','หี','แตด','เย็ด','เหี้ย','เชี่ย','สัส','อีดอก','ดอกทอง','ระยำ','ส้นตีน','fuck','shit','bitch'];
      const low = txt.toLowerCase();
      const badHits = badList.filter(w => low.includes(w)).length;
      if (badHits > 0 && !me.isAdmin) {
        const rec = persistentRecords.get(me.name) || {};
        rec.profaneStrikes = (rec.profaneStrikes || 0) + badHits;
        if (rec.wasMuted && rec.profaneStrikes >= 2) {
          rec.banned = true;
          rec.banReason = 'AI คุมกฎ: พูดคำหยาบซ้ำหลังถูกแบนไมค์ (แบนถาวร)';
          persistentRecords.set(me.name, rec);
          safeSend(ws, JSON.stringify({ type: 'banned', reason: rec.banReason }));
          ws.close();
          return;
        }
        rec.wasMuted = true;
        persistentRecords.set(me.name, rec);
        safeSend(ws, JSON.stringify({ type: 'chat', name: 'P-LANJET', text: 'AI แบนไมค์/แชทชั่วคราว (พูดคำหยาบ)' }));
        return;
      }
      if (txt) broadcast({ type: 'chat', name: me.name, text: txt });
    } else if (msg.type === 'owner_bind' && (msg.key === ADMIN_KEY || msg.key === 'PLANJET-999')) {
      const gEmail = String(msg.googleEmail || '').trim().toLowerCase();
      const devId = String(msg.deviceId || '').trim();
      if (gEmail !== OWNER_GOOGLE_EMAIL || !devId) {
        safeSend(ws, JSON.stringify({ type: 'admin_denied', reason: 'สิทธิ์แอดมินล็อกไว้เฉพาะอีเมลเจ้าของเกม (' + OWNER_GOOGLE_EMAIL + ') เท่านั้น' }));
        return;
      }
      if (!ownerLock) {
        ownerLock = { googleEmail: OWNER_GOOGLE_EMAIL, deviceId: devId, ip: clientIp };
        saveOwnerLock();
      }
      if (ownerLock.googleEmail === gEmail && ownerLock.deviceId === devId && ownerLock.ip === clientIp) {
        for (const p of players.values()) { p.isAdmin = false; p.invis = false; }
        me.isAdmin = true;
        me.googleEmail = gEmail;
        safeSend(ws, JSON.stringify({ type: 'admin_ok', googleEmail: gEmail, ip: clientIp }));
      } else {
        safeSend(ws, JSON.stringify({ type: 'admin_denied', reason: 'IP หรือเครื่องไม่ตรงกับเจ้าของเกมที่ล็อกไว้' }));
      }
    } else if (msg.type === 'admin_auth' && msg.key === ADMIN_KEY) {
      const gEmail = String(msg.googleEmail || '').trim().toLowerCase();
      const devId = String(msg.deviceId || '').trim();
      if (gEmail === OWNER_GOOGLE_EMAIL && ownerLock && ownerLock.googleEmail === gEmail && ownerLock.ip === clientIp && (!devId || ownerLock.deviceId === devId)) {
        for (const p of players.values()) { p.isAdmin = false; p.invis = false; }
        me.isAdmin = true;
        me.googleEmail = gEmail;
        safeSend(ws, JSON.stringify({ type: 'admin_ok', googleEmail: gEmail, ip: clientIp }));
      } else {
        safeSend(ws, JSON.stringify({ type: 'admin_denied', reason: 'IP เครื่อง หรืออีเมลไม่ตรงกับเจ้าของเกม' }));
      }
    } else if (msg.type === 'admin_list_players') {
      if (!isVerifiedOwner(me, clientIp)) return;
      const list = Array.from(players.values()).map(p => ({
        id: p.id, name: p.name, career: p.career,
        x: Math.round(p.x), z: Math.round(p.z),
        isSelf: p.id === me.id, invis: !!p.invis
      }));
      safeSend(ws, JSON.stringify({ type: 'admin_players_list', players: list }));
    } else if (msg.type === 'admin_ban_player') {
      if (!isVerifiedOwner(me, clientIp)) return;
      const target = players.get(String(msg.targetId || ''));
      if (!target || target.id === me.id) return;
      const reason = String(msg.reason || 'แอดมินสั่งแบนถาวร').slice(0, 80);
      if (target.ip && (!ownerLock || target.ip !== ownerLock.ip)) bannedIps.add(target.ip);
      const rec = persistentRecords.get(target.name) || {};
      rec.banned = true; rec.banReason = reason;
      persistentRecords.set(target.name, rec);
      safeSend(target.ws, JSON.stringify({ type: 'banned', reason }));
      try { target.ws.close(); } catch (_) {}
      players.delete(target.id);
      safeSend(ws, JSON.stringify({ type: 'admin_action_ok', msg: `แบน ${target.name} ถาวรแล้ว` }));
    } else if (msg.type === 'admin_invis') {
      if (!isVerifiedOwner(me, clientIp)) return;
      me.invis = Boolean(msg.invis);
    } else if (msg.type === 'admin_world_obj') {
      if (!isVerifiedOwner(me, clientIp)) return;
      const act = msg.action;
      if (act === 'add' && msg.obj) {
        if (worldObjects.length >= 200) worldObjects.shift();
        const obj = {
          id: 'obj_' + (nextObjId++),
          kind: String(msg.obj.kind || 'barrier').slice(0, 24),
          x: Number(msg.obj.x) || 0,
          y: Number(msg.obj.y) || 0,
          z: Number(msg.obj.z) || 0,
          ry: Number(msg.obj.ry) || 0,
          scale: Math.max(0.3, Math.min(5, Number(msg.obj.scale) || 1))
        };
        worldObjects.push(obj);
        broadcast({ type: 'world_objects', objects: worldObjects });
      } else if (act === 'move' && msg.obj) {
        const found = worldObjects.find(o => o.id === msg.obj.id);
        if (found) {
          if (Number.isFinite(Number(msg.obj.x))) found.x = Number(msg.obj.x);
          if (Number.isFinite(Number(msg.obj.y))) found.y = Number(msg.obj.y);
          if (Number.isFinite(Number(msg.obj.z))) found.z = Number(msg.obj.z);
          if (Number.isFinite(Number(msg.obj.ry))) found.ry = Number(msg.obj.ry);
          broadcast({ type: 'world_objects', objects: worldObjects });
        }
      } else if (act === 'delete' && msg.id) {
        const idx = worldObjects.findIndex(o => o.id === msg.id);
        if (idx >= 0) {
          worldObjects.splice(idx, 1);
          broadcast({ type: 'world_objects', objects: worldObjects });
        }
      } else if (act === 'clear') {
        worldObjects.length = 0;
        broadcast({ type: 'world_objects', objects: worldObjects });
      }
    }
  });

  ws.on('close', () => {
    const leftConns = Math.max(0, (ipConnCounts.get(clientIp) || 1) - 1);
    if (leftConns === 0) ipConnCounts.delete(clientIp); else ipConnCounts.set(clientIp, leftConns);
    const me = players.get(id);
    if (me && me.wanted > 0) {
      const rec = persistentRecords.get(me.name) || {};
      rec.wanted = me.wanted;
      persistentRecords.set(me.name, rec);
    }
    players.delete(id);
  });
  ws.on('error', () => { players.delete(id); });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => console.log(`ลานซิตี้ RP ออนไลน์ รองรับ ${MAX_PLAYERS} คน บนพอร์ต ${PORT}`));
