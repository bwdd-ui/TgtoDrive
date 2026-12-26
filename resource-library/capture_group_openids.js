'use strict';
/* 一次性监听：读取 4 个分类机器人，等待被 @ 后记录 CF 群的 group_openid。
 * 只监听，不发消息。运行方式：node capture_group_openids.js
 * 结果写入 server-data/captured-groups.json。
 */
const fs = require('fs');
const https = require('https');
const WebSocket = require('ws');
const path = require('path');
const BOTS = path.join(__dirname, 'server-data', 'bots.json');
const OUT = path.join(__dirname, 'server-data', 'captured-groups.json');
const DURATION = Number(process.env.CAPTURE_MS || 900000);
const bots = JSON.parse(fs.readFileSync(BOTS, 'utf8'));
const results = {};
try { if (fs.existsSync(OUT)) Object.assign(results, JSON.parse(fs.readFileSync(OUT, 'utf8'))); } catch (e) {}

function req(url, opts, body) {
  return new Promise((resolve, reject) => {
    const u = new URL(url);
    const r = https.request({ hostname: u.hostname, path: u.pathname + u.search, method: (opts && opts.method) || 'GET', headers: (opts && opts.headers) || {}, timeout: 20000 }, res => {
      const b = []; res.on('data', c => b.push(c)); res.on('end', () => resolve({ status: res.statusCode, text: Buffer.concat(b).toString('utf8') }));
    });
    r.on('timeout', () => r.destroy(new Error('timeout'))); r.on('error', reject); if (body) r.write(body); r.end();
  });
}
async function token(bot) {
  const res = await req('https://bots.qq.com/app/getAppAccessToken', { method: 'POST', headers: { 'Content-Type': 'application/json' } }, JSON.stringify({ appId: String(bot.appId), clientSecret: String(bot.secret) }));
  const j = JSON.parse(res.text); if (!j.access_token) throw new Error('token fail ' + (j.message || res.status)); return j.access_token;
}
async function gateway(tok) {
  const res = await req('https://api.sgroup.qq.com/gateway/bot', { headers: { Authorization: 'QQBot ' + tok } });
  const j = JSON.parse(res.text); if (!j.url) throw new Error('gateway fail'); return j.url;
}
function save() { fs.writeFileSync(OUT, JSON.stringify(results, null, 2)); }
function add(role, groupOpenid, content) {
  results[role] = results[role] || [];
  if (!results[role].some(x => x.groupOpenid === groupOpenid)) {
    results[role].push({ groupOpenid: groupOpenid, content: String(content || '').slice(0, 120), at: new Date().toISOString() });
    save();
  }
  console.log('[CAPTURE] ' + role + ' group=' + groupOpenid + ' content=' + String(content || '').slice(0, 80));
}
async function start(role, bot) {
  if (bot.groupOpenid) { console.log('[SKIP] ' + role + ' already has group openid'); return; }
  const tok = await token(bot);
  const gw = await gateway(tok);
  const ws = new WebSocket(gw, { headers: { Authorization: 'QQBot ' + tok, 'X-Union-Appid': String(bot.appId) } });
  let hb = null;
  ws.on('open', () => console.log('[READY] ' + role + ' connected'));
  ws.on('message', buf => {
    let p; try { p = JSON.parse(buf.toString('utf8')); } catch (e) { return; }
    if (p.op === 10) {
      ws.send(JSON.stringify({ op: 2, d: { token: 'QQBot ' + tok, intents: 1 << 25, shard: [0, 1], properties: {} } }));
      const iv = Number(p.d && p.d.heartbeat_interval) || 30000;
      hb = setInterval(() => { try { ws.send(JSON.stringify({ op: 1, d: null })); } catch (e) {} }, iv);
    } else if (p.op === 0) {
      if (p.t === 'READY') console.log('[CAPTURE] ' + role + ' Ready');
      if (p.t === 'GROUP_AT_MESSAGE_CREATE' || p.t === 'GROUP_MESSAGE_CREATE') {
        const d = p.d || {};
        if (d.group_openid) add(role, String(d.group_openid), d.content);
      }
    } else if (p.op === 9 || p.op === 7) { try { ws.close(); } catch (e) {} }
  });
  ws.on('error', e => console.log('[ERR] ' + role + ': ' + e.message));
  ws.on('close', () => { if (hb) clearInterval(hb); console.log('[CLOSE] ' + role); });
}
(async () => {
  for (const [role, bot] of Object.entries(bots)) {
    try { await start(role, bot); } catch (e) { console.log('[ERR] ' + role + ': ' + e.message); }
  }
  console.log('[CAPTURE] listening ' + Math.round(DURATION / 60000) + ' min; ask user to @ the 4 bots in CF group with a message containing 绑定');
  setTimeout(() => { console.log('[CAPTURE] done'); process.exit(0); }, DURATION);
})();
