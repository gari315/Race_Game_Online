'use strict';
/*
 * F1 レースゲーム オンライン対戦サーバー
 * Node.js + ws による WebSocket サーバー。
 * - ルームコードはひらがな一文字、最大5人/部屋
 * - レース中の状態は中継のみ（サーバーは最新の state を保持しない）
 * - ゴールの着順はサーバーが確定する
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_MEMBERS = 5;
const HIRAGANA = [...'あいうえおかきくけこさしすせそたちつてとなにぬねのはひふへほまみむめもやゆよらりるれろわをん'];
const DEFAULT_SETTINGS = { course: 0, mode: 0, ai: true, aiCount: 4, level: 0, crash: 1, jump: 1, pen: 1 }; // [v103] pen=ペナルティ全体(1=あり) // [v81] jump=フライングのペナルティ(1=あり/+5秒, 0=なし) // [v48] aiCount=AI台数(0..8), level=AIレベル(0..5、5=適応) // [v71] crash=クラッシュ3段階(0=なし/1=今ぐらい/2=大クラッシュ) // [v40] mode=レースモード(0..3)
const STATE_FIELDS = ['x', 'z', 'heading', 'vx', 'vz', 'steer', 'progress', 'lap'];

/* ---------------- HTTP（ヘルスチェック用） ---------------- */
/* [v26] ゲーム本体（game.html）もこのサーバーから配信する。
   RenderのURLを開くだけでゲームが始まり、クライアントは同じアドレスへ自動接続する。 */
let gameHtml = null;
try { gameHtml = fs.readFileSync(path.join(__dirname, 'game.html')); } catch (e) { gameHtml = null; }

const server = http.createServer((req, res) => {
  if (req.method === 'GET' && req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('F1 online server OK');
  } else if (req.method === 'GET' && req.url === '/') {
    if (gameHtml) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(gameHtml);
    } else {
      res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('F1 online server OK (game.html not found)');
    }
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Not Found');
  }
});

const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });

/* ---------------- 部屋の状態 ---------------- */
// rooms: code -> {
//   code, hostId, settings:{course,mode,ai,level}, phase:'lobby'|'racing', // [v33]
//   members:[{id,name,ws,spectator}]  // 参加順＝グリッド順
//   racers:[{id,name,status:'racing'|'finished'|'gone',place}]  // そのレースの参加者
//   finishCount, firstGoal, raceOver
// }
const rooms = new Map();

let idCounter = 0;
function newPlayerId() {
  idCounter += 1;
  return 'p' + idCounter.toString(36) + Math.random().toString(36).slice(2, 6);
}

function send(ws, obj) {
  if (ws && ws.readyState === ws.OPEN) {
    try { ws.send(JSON.stringify(obj)); } catch (e) { /* 切断中の送信失敗は無視 */ }
  }
}

function broadcast(room, obj, exceptId) {
  for (const m of room.members) {
    if (exceptId && m.id === exceptId) continue;
    send(m.ws, obj);
  }
}

function roomSnapshot(room) {
  return {
    t: 'room',
    code: room.code,
    hostId: room.hostId,
    members: room.members.map(m => ({ id: m.id, name: m.name, spectator: m.spectator })),
    settings: { course: room.settings.course, mode: room.settings.mode, ai: room.settings.ai, aiCount: room.settings.aiCount, level: room.settings.level, crash: room.settings.crash, jump: room.settings.jump }, // [v48] [v81]
    phase: room.phase,
    gridClaims: room.gridClaims || {}, // [v94]
  };
}

function broadcastRoom(room) {
  broadcast(room, roomSnapshot(room));
}

function sendError(ws, msg) {
  send(ws, { t: 'error', msg });
}

function isFiniteNumber(v) {
  return typeof v === 'number' && Number.isFinite(v);
}

function cleanName(name) {
  if (typeof name !== 'string') return 'プレイヤー';
  const n = name.trim().slice(0, 12);
  return n.length > 0 ? n : 'プレイヤー';
}

function isValidCode(code) {
  return typeof code === 'string' && [...code].length === 1 && HIRAGANA.includes(code);
}

/* ---------------- レース終了判定 ---------------- */
function checkRaceOver(room) {
  if (room.phase !== 'racing' || room.raceOver) return;
  if (!room.racers || room.racers.length === 0) return;
  const allDone = room.racers.every(r => r.status === 'finished' || r.status === 'gone');
  if (!allDone) return;
  room.raceOver = true;
  const results = room.racers
    .slice()
    .sort((a, b) => {
      if (a.place == null && b.place == null) return 0;
      if (a.place == null) return 1;
      if (b.place == null) return -1;
      return a.place - b.place;
    })
    .map(r => ({ id: r.id, name: r.name, place: r.place }));
  broadcast(room, { t: 'raceOver', results });
}

/* ---------------- 各メッセージの処理 ---------------- */
function handleCreate(ws, msg) {
  if (ws.roomCode) { sendError(ws, '既に部屋に入っています'); return; }
  let code = msg.code;
  if (code === undefined || code === null || code === '') {
    code = HIRAGANA.find(c => !rooms.has(c));
    if (!code) { sendError(ws, '空いているルームコードがありません'); return; }
  } else {
    if (!isValidCode(code)) { sendError(ws, 'ルームコードはひらがな一文字で指定してください'); return; }
    if (rooms.has(code)) { sendError(ws, 'そのルームコードは既に使われています'); return; }
  }
  const room = {
    code,
    hostId: ws.playerId,
    settings: { course: DEFAULT_SETTINGS.course, mode: DEFAULT_SETTINGS.mode, ai: DEFAULT_SETTINGS.ai, aiCount: DEFAULT_SETTINGS.aiCount, level: DEFAULT_SETTINGS.level, crash: DEFAULT_SETTINGS.crash, jump: DEFAULT_SETTINGS.jump, pen: DEFAULT_SETTINGS.pen }, // [v48] [v81] [v103]
    phase: 'lobby',
    members: [],
    racers: [],
    finishCount: 0,
    firstGoal: false,
    raceOver: false,
    gridClaims: {}, // [v94] グリッド確保（slot -> memberId）。ロビー中のみ有効
    scOn: false, scTimer: null, // [v103] セーフティカー（サーバーが正）
  };
  room.members.push({ id: ws.playerId, name: cleanName(msg.name), ws, spectator: false });
  rooms.set(code, room);
  ws.roomCode = code;
  broadcastRoom(room);
}

function handleJoin(ws, msg) {
  if (ws.roomCode) { sendError(ws, '既に部屋に入っています'); return; }
  const room = typeof msg.code === 'string' ? rooms.get(msg.code) : null;
  if (!room) { sendError(ws, '部屋が見つかりません'); return; }
  if (room.members.length >= MAX_MEMBERS) { sendError(ws, '部屋が満員です（最大5人）'); return; }
  // レース中に参加した人は観戦者として入る（次のレースから通常参加）
  const member = {
    id: ws.playerId,
    name: cleanName(msg.name),
    ws,
    spectator: room.phase === 'racing',
  };
  room.members.push(member);
  ws.roomCode = room.code;
  broadcastRoom(room);
}

function handleSettings(ws, room, member, msg) {
  if (room.hostId !== member.id) { sendError(ws, '設定の変更はホストのみ可能です'); return; }
  const s = room.settings;
  if (isFiniteNumber(msg.course)) s.course = Math.max(0, Math.min(99, Math.trunc(msg.course)));
  if (isFiniteNumber(msg.mode)) s.mode = Math.max(0, Math.min(3, Math.trunc(msg.mode))); // [v40]
  if (typeof msg.ai === 'boolean') s.ai = msg.ai;
  if (isFiniteNumber(msg.aiCount)) { s.aiCount = Math.max(0, Math.min(8, Math.trunc(msg.aiCount))); s.ai = s.aiCount > 0; } // [v48]
  if (isFiniteNumber(msg.level)) s.level = Math.max(0, Math.min(5, Math.trunc(msg.level))); // [v48] 適応(5)まで
  if (typeof msg.crash === 'boolean') s.crash = msg.crash ? 1 : 0; // [v47] 旧クライアント互換
  else if (typeof msg.crash === 'number') s.crash = Math.max(0, Math.min(2, msg.crash | 0)); // [v71] 3段階
  if (isFiniteNumber(msg.jump)) s.jump = msg.jump ? 1 : 0; // [v81]
  if (isFiniteNumber(msg.pen)) s.pen = msg.pen ? 1 : 0; // [v103]
  broadcast(room, { t: 'settings', course: s.course, mode: s.mode, ai: s.ai, aiCount: s.aiCount, level: s.level, crash: s.crash, jump: s.jump, pen: s.pen }); // [v48] [v81] [v103]
}

// [v94] グリッド（スタート位置）の確保をサーバーが仲裁する。先着優先で、他人の枠は取れない。
// 自分の確保は付け替え可能（古い枠は外れる）。範囲は「レーサー人数＋AI台数」の枠まで
function handleGridClaim(ws, room, member, msg) {
  if (room.phase !== 'lobby') return;
  if (member.spectator) return;
  if (!isFiniteNumber(msg.slot)) return;
  const total = room.members.filter(m => !m.spectator).length + (room.settings.aiCount | 0);
  const s = Math.trunc(msg.slot);
  if (s < 0 || s >= total) return;
  if (!room.gridClaims) room.gridClaims = {};
  const holder = room.gridClaims[s];
  if (holder && holder !== member.id) {
    send(ws, { t: 'grid', claims: room.gridClaims }); // 取れなかった本人に現状を送り返す
    return;
  }
  for (const k of Object.keys(room.gridClaims)) {
    if (room.gridClaims[k] === member.id) delete room.gridClaims[k];
  }
  room.gridClaims[s] = member.id;
  broadcast(room, { t: 'grid', claims: room.gridClaims });
}

// [v103] セーフティカー：リタイア発生（scReq / retire）で30秒出動する。追加の scReq で延長する
function scTrigger103(room) {
  if (room.phase !== 'racing' || room.raceOver) return;
  if (room.settings.pen === 0) return; // [v103] ペナルティOFFの部屋では出さない
  if (room.scTimer) clearTimeout(room.scTimer);
  room.scOn = true;
  broadcast(room, { t: 'sc', on: 1, dur: 30 });
  room.scTimer = setTimeout(() => { room.scOn = false; room.scTimer = null; broadcast(room, { t: 'sc', on: 0 }); }, 30000);
}
function scClear103(room) {
  if (room.scTimer) { clearTimeout(room.scTimer); room.scTimer = null; }
  room.scOn = false;
}

function handleStart(ws, room, member) {
  if (room.hostId !== member.id) { sendError(ws, 'レースの開始はホストのみ可能です'); return; }
  if (room.phase !== 'lobby') return;
  room.phase = 'racing';
  room.finishCount = 0;
  room.firstGoal = false;
  room.raceOver = false;
  scClear103(room); // [v103]
  // 観戦者でないメンバーが参加順（＝グリッド順）でレーサーになる
  const countDur81 = 3800 + Math.floor(Math.random() * 1200); // [v81] F1式ライト：点灯3.4秒＋ランダムな間0.4〜1.6秒
  const startAt92 = Date.now() + 1800 + countDur81; // [v92] カウント開始（startAt-countDur）を配信遅延ぶん（1.8秒）未来に置く。従来はサーバー送信時刻が起点で、遅れて届いたクライアントは点灯の途中からしか見えなかった（3灯問題の一因）
  room.racers = room.members
    .filter(m => !m.spectator)
    .map(m => ({ id: m.id, name: m.name, status: 'racing', place: null }));
  // [v94] グリッド確定：確保済みの枠を優先し、未選択者は残りの枠を参加順に自動配置する。
  // 確保が現在の枠数（メンバー数＋AI台数）を超えていたら無効として自動配置に回す
  const grid94 = {};
  {
    const totalSlots94 = room.racers.length + (room.settings.aiCount | 0);
    const taken94 = new Set();
    const claims94 = room.gridClaims || {};
    for (const r of room.racers) {
      for (const k of Object.keys(claims94)) {
        if (claims94[k] !== r.id) continue;
        const s = +k;
        if (Number.isInteger(s) && s >= 0 && s < totalSlots94 && !taken94.has(s)) { grid94[r.id] = s; taken94.add(s); }
      }
    }
    let nf94 = 0;
    for (const r of room.racers) {
      if (grid94[r.id] != null) continue;
      while (taken94.has(nf94)) nf94++;
      grid94[r.id] = nf94; taken94.add(nf94);
    }
  }
  // [v44] プレイヤーの識別色（順位表とマップの丸）をランダムに割り当てる。全クライアントで一致させるためサーバーが決める
  const palette = ['#ff3b30', '#3a9bff', '#ffd60a', '#34c759', '#c77dff'];
  for (let i = palette.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [palette[i], palette[j]] = [palette[j], palette[i]]; }
  room.colors = palette;
  broadcast(room, {
    t: 'start',
    colors: room.colors,
    startAt: startAt92, countDur: countDur81, // [v81] 消灯までの時間（ランダム）を全員で共有 [v92] startAt=カウント開始時刻（送信から1.8秒後）＋countDur
    settings: { course: room.settings.course, mode: room.settings.mode, ai: room.settings.ai, aiCount: room.settings.aiCount, level: room.settings.level, crash: room.settings.crash, jump: room.settings.jump }, // [v48] [v81]
    members: room.racers.map(r => ({ id: r.id, name: r.name })),
    grid: grid94, // [v94] 確定したグリッド割当（pid -> slot）
  });
}

function handleState(ws, room, member, msg) {
  if (room.phase !== 'racing') return;
  // レース参加中（走行中）のプレイヤー以外の中継はしない
  const racer = room.racers.find(r => r.id === member.id);
  if (!racer || racer.status !== 'racing') return;
  const out = { t: 'state', id: member.id };
  for (const f of STATE_FIELDS) {
    if (!isFiniteNumber(msg[f])) return; // 有限数でないフィールドがあれば中継しない
    out[f] = msg[f];
  }
  if (isFiniteNumber(msg.pen)) out.pen = msg.pen; // [v103] 任意項目：無いクライアントの state はそのまま通す
  if (isFiniteNumber(msg.dnf)) out.dnf = msg.dnf; // [v103]
  broadcast(room, out, member.id);
}

function handleHit(ws, room, member, msg) {
  const out = Object.assign({}, msg, { t: 'hit', from: member.id });
  const target = typeof msg.target === 'string'
    ? room.members.find(m => m.id === msg.target)
    : null;
  if (target && target.id !== member.id) {
    send(target.ws, out); // 対象本人がいれば本人へ
  } else {
    broadcast(room, out, member.id); // それ以外は本人以外全員へ
  }
}

function handleFinish(ws, room, member) {
  if (room.phase !== 'racing') return;
  const racer = room.racers.find(r => r.id === member.id);
  if (!racer || racer.status !== 'racing') return; // 二重申告・観戦者は無視
  racer.status = 'finished';
  room.finishCount += 1;
  racer.place = room.finishCount;
  broadcast(room, { t: 'finished', id: member.id, place: racer.place });
  if (racer.place === 1) {
    room.firstGoal = true;
    broadcast(room, { t: 'firstGoal' });
  }
  checkRaceOver(room);
}

function handleRetire(ws, room, member) {
  if (room.phase !== 'racing') return;
  const racer = room.racers.find(r => r.id === member.id);
  if (!racer || racer.status !== 'racing') return;
  racer.status = 'gone';
  member.spectator = true; // 観戦者化（車は消える）
  scTrigger103(room); // [v103] リタイアが出たらセーフティカー
  broadcast(room, { t: 'gone', id: member.id, reason: 'retire' });
  broadcastRoom(room);
  checkRaceOver(room);
}

function handleNext(ws, room, member) {
  if (room.phase !== 'racing') return;
  // 1位がゴールした後（またはレース終了後）のみ受理する
  if (!room.firstGoal && !room.raceOver) return;
  room.phase = 'lobby';
  room.racers = [];
  room.finishCount = 0;
  room.firstGoal = false;
  room.raceOver = false;
  scClear103(room); // [v103]
  room.gridClaims = {}; // [v94] 次のレースでは選び直す
  for (const m of room.members) m.spectator = false; // 全員の状態をリセット
  broadcast(room, {
    t: 'toLobby',
    settings: { course: room.settings.course, mode: room.settings.mode, ai: room.settings.ai, aiCount: room.settings.aiCount, level: room.settings.level, crash: room.settings.crash, jump: room.settings.jump }, // [v48] [v81]
  });
  broadcastRoom(room);
}

function handleLeave(ws) {
  const code = ws.roomCode;
  if (!code) return;
  ws.roomCode = null;
  const room = rooms.get(code);
  if (!room) return;
  const idx = room.members.findIndex(m => m.id === ws.playerId);
  if (idx === -1) return;
  const member = room.members[idx];
  room.members.splice(idx, 1);
  if (room.gridClaims) { // [v94] 退出したメンバーの確保は外す
    for (const k of Object.keys(room.gridClaims)) {
      if (room.gridClaims[k] === member.id) delete room.gridClaims[k];
    }
  }
  if (room.phase === 'racing') {
    const racer = room.racers.find(r => r.id === member.id);
    if (racer && racer.status === 'racing') racer.status = 'gone';
  }
  if (room.members.length === 0) {
    rooms.delete(code); // 部屋が空になったら削除
    return;
  }
  broadcast(room, { t: 'gone', id: member.id, reason: 'left' });
  if (room.hostId === member.id) {
    room.hostId = room.members[0].id; // 参加順で次の現役メンバーがホストに
  }
  broadcastRoom(room);
  checkRaceOver(room);
}

/* ---------------- 接続処理 ---------------- */
wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.playerId = newPlayerId();
  ws.roomCode = null;
  ws.on('pong', () => { ws.isAlive = true; });

  send(ws, { t: 'welcome', id: ws.playerId });

  ws.on('message', (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch (e) {
      return; // 不正なJSONは無視
    }
    if (!msg || typeof msg !== 'object' || typeof msg.t !== 'string') return;

    if (msg.t === 'create') { handleCreate(ws, msg); return; }
    if (msg.t === 'join') { handleJoin(ws, msg); return; }

    const room = ws.roomCode ? rooms.get(ws.roomCode) : null;
    if (!room) return;
    const member = room.members.find(m => m.id === ws.playerId);
    if (!member) { ws.roomCode = null; return; }

    switch (msg.t) {
      case 'settings': handleSettings(ws, room, member, msg); break;
      case 'gridClaim': handleGridClaim(ws, room, member, msg); break; // [v94]
      case 'start': handleStart(ws, room, member); break;
      case 'state': handleState(ws, room, member, msg); break;
      case 'hit': handleHit(ws, room, member, msg); break;
      case 'finish': handleFinish(ws, room, member); break;
      case 'retire': handleRetire(ws, room, member); break;
      case 'scReq': scTrigger103(room); break; // [v103]
      case 'next': handleNext(ws, room, member); break;
      case 'leave': handleLeave(ws); break;
      default: break; // 未知のメッセージは無視
    }
  });

  ws.on('close', () => { handleLeave(ws); }); // 切断も leave と同じ処理
  ws.on('error', () => { /* close イベント側で処理する */ });
});

/* ---------------- 死活監視（30秒ごとに ping） ---------------- */
const pingTimer = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      ws.terminate(); // 応答のない接続は切断（close 経由で退出処理が走る）
      return;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) { /* 無視 */ }
  });
}, 30000);
wss.on('close', () => clearInterval(pingTimer));

server.listen(PORT, () => {
  console.log('F1 online server listening on port ' + PORT);
});
