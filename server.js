#!/usr/bin/env node
/**
 * 对讲机中转服务器（零依赖，Node >= 14）
 *  - HTTP: /health 健康检查、/ 状态页
 *  - WebSocket: /ws  房间语音中继
 *
 * 启动:  node server.js          # 默认 8080 端口
 *        PORT=3000 node server.js
 *
 * 线上部署时由平台/网关做 TLS，App 里填 wss://你的域名/ws 即可。
 */
'use strict';

const http = require('http');
const crypto = require('crypto');

const PORT = Number(process.env.PORT || 8080);
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const MAX_MEMBERS = 32;
const MAX_AUDIO_BYTES = 2048;      // 一帧 ADPCM 最多 2KB（约 250ms 语音）
const IDLE_TIMEOUT_MS = 90000;     // 90s 没任何数据就当掉线
const MAX_FRAME_PER_SEC = 120;     // 每连接每秒帧数上限（防滥用）

// 帧类型（第一个字节）
const T_HELLO = 0x01;   // c->s  {"room","pass","name"}
const T_WELCOME = 0x02; // s->c  {"id","room","members":[{"id","name"}]}
const T_AUDIO = 0x03;   // c->s [payload]  s->c [id][payload]
const T_META = 0x04;    // s->c  {"t":"join"|"leave"|"talk","id","name","on"}
const T_PING = 0x05;    // c->s  [4字节时间戳]
const T_PONG = 0x06;    // s->c  原样回传
const T_ERROR = 0x07;   // s->c  {"msg"}

let nextConnId = 1;
const rooms = new Map(); // key -> {code, members:Set<conn>, createdAt}

function log(...a) { console.log(new Date().toISOString().slice(11, 19), ...a); }

// ---------- WebSocket 基础 ----------

function wsAccept(key) {
  return crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
}

function wsEncode(opcode, payload) {
  const len = payload.length;
  let head;
  if (len < 126) {
    head = Buffer.from([0x80 | opcode, len]);
  } else if (len < 65536) {
    head = Buffer.alloc(4);
    head[0] = 0x80 | opcode; head[1] = 126; head.writeUInt16BE(len, 2);
  } else {
    head = Buffer.alloc(10);
    head[0] = 0x80 | opcode; head[1] = 127;
    head.writeUInt32BE(0, 2); head.writeUInt32BE(len, 6);
  }
  return Buffer.concat([head, payload]);
}

/**
 * 解析 socket 上累积的帧。onFrame(opcode, payload) 返回 false 表示要关闭。
 * 只处理 FIN=1 的单帧（客户端每帧都很小，不会分片）。
 */
function wsParser(onFrame) {
  let buf = Buffer.alloc(0);
  return function feed(chunk) {
    buf = buf.length ? Buffer.concat([buf, chunk]) : chunk;
    while (buf.length >= 2) {
      const b0 = buf[0], b1 = buf[1];
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let off = 2;
      if (len === 126) {
        if (buf.length < 4) return;
        len = buf.readUInt16BE(2); off = 4;
      } else if (len === 127) {
        if (buf.length < 10) return;
        len = buf.readUInt32BE(6); off = 10;
      }
      if (len > 1024 * 1024) { onFrame(-1, null); return; } // 超长直接踢
      const need = off + (masked ? 4 : 0) + len;
      if (buf.length < need) return;
      let payload;
      if (masked) {
        const mask = buf.slice(off, off + 4);
        payload = Buffer.alloc(len);
        for (let i = 0; i < len; i++) payload[i] = buf[off + 4 + i] ^ mask[i & 3];
      } else {
        payload = Buffer.from(buf.slice(off, off + len));
      }
      buf = buf.slice(need);
      if (onFrame(opcode, payload) === false) return;
    }
  };
}

// ---------- HTTP ----------

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/health') {
    let n = 0; rooms.forEach(r => n += r.members.size);
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, members: n, uptime: Math.round(process.uptime()) }));
    return;
  }
  if (url === '/' || url === '/index.html') {
    let rows = '';
    rooms.forEach(r => {
      rows += '<tr><td>' + esc(r.code) + '</td><td>' + r.members.size + '</td></tr>';
    });
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
    res.end('<!doctype html><meta name="viewport" content="width=device-width,initial-scale=1">'
      + '<title>对讲机中转服务</title>'
      + '<body style="font:15px/1.6 system-ui;padding:24px;max-width:640px;margin:auto">'
      + '<h2>对讲机中转服务运行中</h2>'
      + '<p>把 <code>' + esc(req.headers.host || '') + '</code> 填进 App 的服务器地址（前面加 <b>wss://</b>，后面加 <b>/ws</b>）。</p>'
      + '<p>当前 ' + rooms.size + ' 个房间</p>'
      + (rows ? '<table border=1 cellpadding=6 style="border-collapse:collapse"><tr><th>房间</th><th>人数</th></tr>' + rows + '</table>' : '')
      + '</body>');
    return;
  }
  res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('not found');
});

function esc(s) { return String(s).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c])); }

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || (req.url || '').split('?')[0] !== '/ws') {
    socket.end('HTTP/1.1 400 Bad Request\r\n\r\n');
    return;
  }
  socket.write('HTTP/1.1 101 Switching Protocols\r\n'
    + 'Upgrade: websocket\r\n'
    + 'Connection: Upgrade\r\n'
    + 'Sec-WebSocket-Accept: ' + wsAccept(key) + '\r\n\r\n');
  socket.setNoDelay(true);
  accept(++nextConnId, socket);
});

// ---------- 连接处理 ----------

function accept(id, socket) {
  const conn = {
    id, socket, room: null, name: '', joinedAt: Date.now(), lastSeen: Date.now(),
    talkOn: false, frames: 0, windowStart: Date.now(), closed: false,
  };
  const send = (opcode, payload) => {
    if (conn.closed) return;
    try { socket.write(wsEncode(opcode, payload)); } catch (e) { close(); }
  };
  conn.send = send;

  const feed = wsParser((opcode, payload) => {
    if (opcode === -1) { close(); return false; }
    conn.lastSeen = Date.now();
    const now = Date.now();
    if (now - conn.windowStart > 1000) { conn.windowStart = now; conn.frames = 0; }
    if (++conn.frames > MAX_FRAME_PER_SEC) { sendJson(T_ERROR, { msg: '发送太快了' }); close(); return false; }

    if (opcode === 0x8) { close(); return false; }          // close
    if (opcode === 0x9) { send(0xA, payload); return; }      // ping -> pong
    if (opcode !== 0x2 && opcode !== 0x1) return;            // 只收二进制
    if (!payload || payload.length < 1) return;

    const type = payload[0];
    const body = payload.slice(1);

    if (type === T_HELLO) {
      handleHello(conn, body, send);
    } else if (type === T_AUDIO) {
      if (!conn.room) return;
      if (body.length === 0 || body.length > MAX_AUDIO_BYTES) return;
      relayAudio(conn, body);
    } else if (type === T_META) {
      handleMeta(conn, body);
    } else if (type === T_PING) {
      send(0x2, Buffer.concat([Buffer.from([T_PONG]), body.slice(0, 8)]));
    }
  });

  socket.on('data', chunk => {
    try { feed(chunk); } catch (e) { log('parse error', e.message); close(); }
  });
  socket.on('error', close);
  socket.on('close', close);
  socket.on('end', close);

  function close() {
    if (conn.closed) return;
    conn.closed = true;
    leaveRoom(conn, true);
    try { socket.destroy(); } catch (e) {}
  }
  conn.close = close;

  // 超时清理
  const timer = setInterval(() => {
    if (conn.closed) { clearInterval(timer); return; }
    if (Date.now() - conn.lastSeen > IDLE_TIMEOUT_MS) { log('idle timeout', conn.name); close(); }
  }, 15000);
  timer.unref && timer.unref();
}

// 控制帧统一走二进制 opcode 0x2，正文第一个字节才是业务类型
function sendJson(type, obj, send) {
  const json = Buffer.from(JSON.stringify(obj), 'utf8');
  send(0x2, Buffer.concat([Buffer.from([type]), json]));
}

function handleHello(conn, body, send) {
  if (conn.room) return;
  let msg;
  try { msg = JSON.parse(body.toString('utf8')); } catch (e) { return; }
  let code = String(msg.room || '').trim().toUpperCase().slice(0, 16);
  if (!code) { sendJson(T_ERROR, { msg: '房间号不能为空' }, send); return; }
  const pass = String(msg.pass || '');
  const name = String(msg.name || '').trim().slice(0, 12) || ('访客' + conn.id);
  const key = code + '#' + (pass ? crypto.createHash('sha1').update(pass).digest('hex').slice(0, 10) : '');

  let room = rooms.get(key);
  if (!room) { room = { code, members: new Set(), createdAt: Date.now() }; rooms.set(key, room); }
  if (room.members.size >= MAX_MEMBERS) { sendJson(T_ERROR, { msg: '房间人满了（最多 ' + MAX_MEMBERS + ' 人）' }, send); return; }

  conn.room = room;
  conn.name = name;
  conn.key = key;
  room.members.add(conn);

  const members = [];
  room.members.forEach(m => members.push({ id: m.id, name: m.name, talk: !!m.talkOn }));
  sendJson(T_WELCOME, { id: conn.id, room: room.code, members }, send);
  broadcast(room, conn, T_META, { t: 'join', id: conn.id, name: conn.name });
  log('join', room.code, name, '#' + conn.id, 'now=' + room.members.size);
}

function handleMeta(conn, body) {
  if (!conn.room) return;
  let msg;
  try { msg = JSON.parse(body.toString('utf8')); } catch (e) { return; }
  if (msg.t === 'talk') {
    conn.talkOn = !!msg.on;
    broadcast(conn.room, conn, T_META, { t: 'talk', id: conn.id, name: conn.name, on: conn.talkOn });
  }
}

function relayAudio(conn, body) {
  const room = conn.room;
  const out = Buffer.allocUnsafe(body.length + 2);
  out[0] = T_AUDIO;
  out[1] = conn.id & 0xff;
  body.copy(out, 2);
  room.members.forEach(m => { if (m !== conn) m.send(0x2, out); });
}

function broadcast(room, except, type, obj) {
  const payload = Buffer.concat([Buffer.from([type]), Buffer.from(JSON.stringify(obj), 'utf8')]);
  room.members.forEach(m => { if (m !== except) m.send(0x2, payload); });
}

function leaveRoom(conn, notify) {
  const room = conn.room;
  if (!room) return;
  room.members.delete(conn);
  if (notify) broadcast(room, conn, T_META, { t: 'leave', id: conn.id, name: conn.name });
  conn.room = null;
  if (room.members.size === 0) {
    rooms.delete(conn.key);
    log('room closed', room.code);
  }
}

server.listen(PORT, () => {
  log('对讲机中转服务已启动  http://0.0.0.0:' + PORT + '  (ws: /ws)');
  if (!process.env.PORT) log('本机测试: ws://<本机IP>:' + PORT + '/ws');
});

process.on('SIGTERM', () => process.exit(0));
process.on('SIGINT', () => process.exit(0));
