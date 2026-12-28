'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 8080);
const HOST = process.env.K_SERVICE ? '0.0.0.0' : '127.0.0.1';
const PUBLIC_DIR = path.join(__dirname, 'public');

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
  '.mp3': 'audio/mpeg',
};

// Lightweight static HTTP server + health endpoint
const server = http.createServer((req, res) => {
  const urlPath = (req.url || '/').split('?')[0];
  if (urlPath === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
    return;
  }

  let filePath = path.join(PUBLIC_DIR, urlPath === '/' ? 'index.html' : urlPath);
  // Prevent directory traversal
  if (!filePath.startsWith(PUBLIC_DIR)) {
    res.writeHead(403);
    res.end('Forbidden');
    return;
  }
  fs.readFile(filePath, (err, data) => {
    if (err) {
      // SPA fallback to index.html
      fs.readFile(path.join(PUBLIC_DIR, 'index.html'), (err2, html) => {
        if (err2) {
          res.writeHead(404);
          res.end('Not found');
          return;
        }
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
        res.end(html);
      });
      return;
    }
    const ext = path.extname(filePath);
    res.writeHead(200, { 'Content-Type': MIME[ext] || 'application/octet-stream' });
    res.end(data);
  });
});

// =========================================================================
// REAL-TIME MULTIPLAYER ROOM HUB (WebSocket)
// =========================================================================
const wss = new WebSocketServer({ server, path: '/ws' });
const MAX_ROOM_PLAYERS = 10; // 5v5 per room
const rooms = new Map(); // code -> { code, clients: Map<id, client>, score: {ally, enemy}, createdAt }
let nextClientId = 1;

function makeCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '';
  for (let i = 0; i < 4; i++) code += chars[Math.floor(Math.random() * chars.length)];
  return rooms.has(code) ? makeCode() : code;
}

function makeRoomObjs() {
  return {
    tower:      { name:'NORTH OUTER NEXUS', team:'enemy', hp:680, maxHp:680, alive:true },
    towerW:     { name:'NORTH WEST NEXUS',  team:'enemy', hp:780, maxHp:780, alive:true },
    towerE:     { name:'NORTH EAST NEXUS',  team:'enemy', hp:780, maxHp:780, alive:true },
    enemyCore:  { name:'NORTH CORE',        team:'enemy', hp:550, maxHp:550, alive:true },
    allyTower:  { name:'SOUTH OUTER NEXUS', team:'ally',  hp:680, maxHp:680, alive:true },
    allyTowerW: { name:'SOUTH WEST NEXUS',  team:'ally',  hp:780, maxHp:780, alive:true },
    allyTowerE: { name:'SOUTH EAST NEXUS',  team:'ally',  hp:780, maxHp:780, alive:true },
    allyCore:   { name:'SOUTH CORE',        team:'ally',  hp:550, maxHp:550, alive:true },
  };
}
const OUTER_NEXUS_POS = {
  tower:      { x:  0, z: -8.0 },
  towerW:     { x:-16, z:-24.0 },
  towerE:     { x: 16, z:-24.0 },
  allyTower:  { x:  0, z:  8.0 },
  allyTowerW: { x:-16, z: 24.0 },
  allyTowerE: { x: 16, z: 24.0 },
};
function isOuterNexusShielded(objs, key) {
  if (key === 'tower' || key === 'allyTower') return false;
  if (key === 'towerW' || key === 'towerE') return !!(objs.tower && objs.tower.alive);
  if (key === 'allyTowerW' || key === 'allyTowerE') return !!(objs.allyTower && objs.allyTower.alive);
  return true;
}
function isServerObjImmune(objs, key) {
  // Outer Nexuses are destroyed by Bomb Planting, not gunfire; Central Cores are shot down once all 3 Outer Nexuses fall!
  if (key === 'enemyCore') return !!(objs.tower.alive || objs.towerW.alive || objs.towerE.alive);
  if (key === 'allyCore') return !!(objs.allyTower.alive || objs.allyTowerW.alive || objs.allyTowerE.alive);
  return true;
}

function getRoom(code, initialMode = 'moba') {
  const c = String(code || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 6);
  if (!c) return null;
  if (!rooms.has(c)) {
    rooms.set(c, {
      code: c,
      mode: initialMode === 'skirmish' ? 'skirmish' : 'moba',
      started: false,
      clients: new Map(),
      score: { ally: 0, enemy: 0 },
      objs: makeRoomObjs(),
      bomb: { planted: false, targetKey: null, targetTeam: null, x: 0, z: 0, timer: 14, byName: '' },
      createdAt: Date.now()
    });
  }
  return rooms.get(c);
}

function safeSend(ws, obj) {
  if (ws.readyState === 1) {
    try { ws.send(JSON.stringify(obj)); } catch (_) {}
  }
}

function broadcast(room, obj, exceptId = null) {
  const raw = JSON.stringify(obj);
  for (const [id, c] of room.clients) {
    if (id === exceptId) continue;
    if (c.ws.readyState === 1) {
      try { c.ws.send(raw); } catch (_) {}
    }
  }
}

function roomRoster(room) {
  const list = [];
  for (const c of room.clients.values()) {
    list.push({
      id: c.id,
      name: c.name,
      team: c.team,
      agent: c.agent,
      kills: c.kills,
      deaths: c.deaths,
      state: c.state,
    });
  }
  return list;
}

function removeClient(client) {
  if (!client.room) return;
  const room = client.room;
  room.clients.delete(client.id);
  broadcast(room, { type: 'leave', id: client.id, name: client.name, count: room.clients.size });
  client.room = null;
  if (room.clients.size === 0) {
    rooms.delete(room.code);
  }
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  const client = {
    id: 'p' + (nextClientId++),
    ws,
    room: null,
    name: 'AGENT',
    team: 'ally',
    agent: 'kestrel',
    kills: 0,
    deaths: 0,
    state: { x: 0, y: 0, z: 22, yaw: 0, pitch: 0, hp: 100, shield: 50, weapon: 'vandal', skin: 'default', crouch: false, alive: true, speed: 0 },
  };

  ws.on('message', (buf) => {
    ws.isAlive = true;
    let msg;
    try { msg = JSON.parse(buf.toString()); } catch (_) { return; }

    switch (msg.type) {
      case 'join': {
        removeClient(client);
        const code = msg.create ? makeCode() : (msg.code || makeCode());
        const room = getRoom(code, msg.create ? msg.roomMode : 'moba');
        if (!room) return;
        if (room.clients.size >= MAX_ROOM_PLAYERS) {
          safeSend(ws, { type: 'error', message: `Room ${room.code} is full (max ${MAX_ROOM_PLAYERS} players — 5v5).` });
          return;
        }
        client.room = room;
        client.name = String(msg.name || 'AGENT').trim().slice(0, 14) || 'AGENT';
        client.agent = ['kestrel', 'viperex', 'pyrox', 'sentinel'].includes(msg.agent) ? msg.agent : 'kestrel';
        // Auto-balance team (respect requested team on reconnect if provided)
        let allies = 0, enemies = 0;
        for (const c of room.clients.values()) {
          if (c.team === 'ally') allies++; else enemies++;
        }
        client.team = (msg.team === 'ally' || msg.team === 'enemy')
          ? msg.team
          : (allies <= enemies ? 'ally' : 'enemy');
        client.kills = 0;
        client.deaths = 0;
        room.clients.set(client.id, client);

        safeSend(ws, {
          type: 'welcome',
          id: client.id,
          code: room.code,
          mode: room.mode || 'moba',
          started: !!room.started,
          team: client.team,
          maxPlayers: MAX_ROOM_PLAYERS,
          count: room.clients.size,
          score: room.score,
          objs: room.objs,
          bomb: room.bomb,
          players: roomRoster(room),
        });
        broadcast(room, {
          type: 'peer_join',
          count: room.clients.size,
          player: {
            id: client.id,
            name: client.name,
            team: client.team,
            agent: client.agent,
            kills: 0,
            deaths: 0,
            state: client.state,
          },
        }, client.id);
        break;
      }

      case 'start_match': {
        if (!client.room) return;
        const room = client.room;
        room.started = true;
        room.score = { ally: 0, enemy: 0 };
        room.objs = makeRoomObjs();
        room.bomb = { planted: false, targetKey: null, targetTeam: null, x: 0, z: 0, timer: 14, byName: '' };
        for (const c of room.clients.values()) { c.kills = 0; c.deaths = 0; }
        broadcast(room, {
          type: 'match_start',
          mode: room.mode || 'moba',
          score: room.score,
          objs: room.objs,
          bomb: room.bomb,
          byName: client.name,
        });
        break;
      }

      case 'switch_mode': {
        if (!client.room) return;
        const room = client.room;
        room.mode = (msg.mode === 'skirmish' || msg.mode === 'moba')
          ? msg.mode
          : (room.mode === 'skirmish' ? 'moba' : 'skirmish');
        room.score = { ally: 0, enemy: 0 };
        room.objs = makeRoomObjs();
        room.bomb = { planted: false, targetKey: null, targetTeam: null, x: 0, z: 0, timer: 14, byName: '' };
        for (const c of room.clients.values()) { c.kills = 0; c.deaths = 0; }
        broadcast(room, {
          type: 'room_mode',
          mode: room.mode,
          started: !!room.started,
          score: room.score,
          objs: room.objs,
          bomb: room.bomb,
          byName: client.name,
        });
        break;
      }

      case 'switch_team': {
        if (!client.room) return;
        client.team = (msg.team === 'ally' || msg.team === 'enemy')
          ? msg.team
          : (client.team === 'ally' ? 'enemy' : 'ally');
        broadcast(client.room, { type: 'peer_meta', id: client.id, team: client.team, agent: client.agent, name: client.name });
        break;
      }

      case 'state': {
        if (!client.room) return;
        if (msg.state && typeof msg.state === 'object') {
          client.state = {
            x: Number(msg.state.x) || 0,
            y: Number(msg.state.y) || 0,
            z: Number(msg.state.z) || 0,
            yaw: Number(msg.state.yaw) || 0,
            pitch: Number(msg.state.pitch) || 0,
            hp: Number(msg.state.hp) || 0,
            shield: Number(msg.state.shield) || 0,
            weapon: String(msg.state.weapon || 'vandal').slice(0, 12),
            skin: String(msg.state.skin || 'default').slice(0, 14),
            crouch: Boolean(msg.state.crouch),
            alive: msg.state.alive !== false,
            speed: Number(msg.state.speed) || 0,
          };
          broadcast(client.room, { type: 'peer_state', id: client.id, state: client.state }, client.id);
        }
        break;
      }

      case 'shot': {
        if (!client.room) return;
        broadcast(client.room, {
          type: 'shot',
          id: client.id,
          x0: msg.x0, y0: msg.y0, z0: msg.z0,
          x1: msg.x1, y1: msg.y1, z1: msg.z1,
          weapon: msg.weapon,
          color: msg.color,
        }, client.id);
        break;
      }

      case 'hit': {
        if (!client.room || !msg.targetId) return;
        const target = client.room.clients.get(msg.targetId);
        if (!target || target.team === client.team) return;
        const dmg = Math.max(0, Math.min(300, Number(msg.dmg) || 0));
        safeSend(target.ws, {
          type: 'damaged',
          fromId: client.id,
          fromName: client.name,
          dmg,
          isHS: Boolean(msg.isHS),
          weapon: String(msg.weapon || 'VANDAL').slice(0, 16),
        });
        break;
      }

      case 'kill': {
        if (!client.room) return;
        const killer = client.room.clients.get(msg.killerId);
        if (killer) {
          killer.kills++;
          if (killer.team === 'ally') client.room.score.ally++;
          else client.room.score.enemy++;
        }
        client.deaths++;
        broadcast(client.room, {
          type: 'kill_event',
          killerId: msg.killerId,
          killerName: msg.killerName || (killer ? killer.name : 'ENEMY'),
          victimId: client.id,
          victimName: client.name,
          weapon: String(msg.weapon || 'VANDAL').slice(0, 16),
          isHS: Boolean(msg.isHS),
          score: client.room.score,
        });
        if (client.room.mode === 'skirmish' && (client.room.score.ally >= 15 || client.room.score.enemy >= 15)) {
          const winnerTeam = client.room.score.ally >= 15 ? 'ally' : 'enemy';
          broadcast(client.room, { type: 'match_win', winnerTeam, byName: killer ? killer.name : 'TEAM', reason: '15 KILLS REACHED' });
          client.room.score = { ally: 0, enemy: 0 };
        }
        break;
      }

      case 'ability': {
        if (!client.room) return;
        broadcast(client.room, {
          type: 'ability',
          id: client.id,
          kind: msg.kind,
          x: msg.x, y: msg.y, z: msg.z,
          vx: msg.vx, vy: msg.vy, vz: msg.vz,
          r: msg.r,
        }, client.id);
        break;
      }

      case 'spike': {
        if (!client.room) return;
        broadcast(client.room, {
          type: 'spike',
          id: client.id,
          action: msg.action,
          site: msg.site,
          x: msg.x, z: msg.z,
        }, client.id);
        break;
      }

      case 'bomb': {
        if (!client.room) return;
        const room = client.room;
        if (msg.action === 'plant') {
          const key = String(msg.key || '');
          const o = room.objs[key];
          const pos = OUTER_NEXUS_POS[key];
          if (!o || !o.alive || !pos || o.team === client.team) return;
          if (isOuterNexusShielded(room.objs, key)) return;
          if (room.bomb.planted) return;
          room.bomb = { planted: true, targetKey: key, targetTeam: o.team, x: pos.x, z: pos.z, timer: 14, byName: client.name };
          broadcast(room, { type: 'bomb_update', action: 'plant', bomb: room.bomb, byName: client.name });
        } else if (msg.action === 'defuse') {
          if (!room.bomb.planted || room.bomb.targetTeam !== client.team) return;
          const defusedTeam = room.bomb.targetTeam;
          room.bomb = { planted: false, targetKey: null, targetTeam: null, x: 0, z: 0, timer: 14, byName: '' };
          broadcast(room, { type: 'bomb_update', action: 'defuse', targetTeam: defusedTeam, bomb: room.bomb, byName: client.name });
        } else if (msg.action === 'explode') {
          if (!room.bomb.planted || !room.bomb.targetKey) return;
          const key = room.bomb.targetKey;
          const o = room.objs[key];
          const byName = room.bomb.byName || client.name;
          room.bomb = { planted: false, targetKey: null, targetTeam: null, x: 0, z: 0, timer: 14, byName: '' };
          if (o && o.alive) {
            o.hp = 0; o.alive = false;
            broadcast(room, { type: 'obj_update', key, hp: 0, alive: false, destroyed: true, byId: client.id, byName, weapon: 'BOMB' });
          }
        }
        break;
      }

      case 'obj_hit': {
        if (!client.room || !msg.key) return;
        const objs = client.room.objs;
        const o = objs && objs[msg.key];
        if (!o || !o.alive) return;
        if (o.team === client.team) return; // Cannot damage own team's core
        if (isServerObjImmune(objs, msg.key)) return; // Only unlocked Core can be shot down
        const dmg = Math.max(1, Math.min(400, Number(msg.dmg) || 0));
        o.hp = Math.max(0, o.hp - dmg);
        const destroyed = o.hp <= 0;
        if (destroyed) o.alive = false;
        broadcast(client.room, {
          type: 'obj_update',
          key: msg.key,
          hp: o.hp,
          alive: o.alive,
          destroyed,
          byId: client.id,
          byName: client.name,
          weapon: String(msg.weapon || 'VANDAL').slice(0, 16),
        });
        if (destroyed && (msg.key === 'enemyCore' || msg.key === 'allyCore')) {
          const winnerTeam = msg.key === 'enemyCore' ? 'ally' : 'enemy';
          broadcast(client.room, { type: 'match_win', winnerTeam, byName: client.name, reason: 'CORE DESTROYED' });
          client.room.objs = makeRoomObjs();
          client.room.bomb = { planted: false, targetKey: null, targetTeam: null, x: 0, z: 0, timer: 14, byName: '' };
        }
        break;
      }

      case 'reset_score': {
        if (!client.room) return;
        client.room.score = { ally: 0, enemy: 0 };
        client.room.objs = makeRoomObjs();
        client.room.bomb = { planted: false, targetKey: null, targetTeam: null, x: 0, z: 0, timer: 14, byName: '' };
        for (const c of client.room.clients.values()) { c.kills = 0; c.deaths = 0; }
        broadcast(client.room, { type: 'score_reset', score: client.room.score, objs: client.room.objs, bomb: client.room.bomb });
        break;
      }

      case 'leave': {
        removeClient(client);
        break;
      }

      case 'ping': {
        safeSend(ws, { type: 'pong', t: msg.t });
        break;
      }
    }
  });

  ws.on('close', () => removeClient(client));
  ws.on('error', () => removeClient(client));
});

// Keepalive ping/pong every 20s so Cloud Run & mobile proxies never drop idle sockets
setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { try { ws.terminate(); } catch (_) {} continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch (_) {}
  }
}, 20000).unref();

// Cleanup stale idle rooms every 5 minutes
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    if (room.clients.size === 0 && now - room.createdAt > 60000) rooms.delete(code);
  }
}, 300000).unref();

server.listen(PORT, HOST, () => {
  console.log(`ValoMobile server listening on http://localhost:${PORT}`);
});
