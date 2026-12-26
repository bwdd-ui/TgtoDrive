'use strict';
/* 多机器人发送池：按角色（123离线/123转存/115离线/115转存）发送群消息。
 * 这些机器人只负责发送，不监听群消息；转存/离线逻辑仍由主服务处理。
 * 配置：server-data/bots.json（appId/secret/groupOpenid）。
 */
const fs = require('fs');
const path = require('path');
const https = require('https');

const DATA_DIR = path.join(__dirname, 'server-data');
const BOTS_FILE = path.join(DATA_DIR, 'bots.json');
const API = 'https://api.sgroup.qq.com';
const tokenCache = new Map(); // role -> { token, exp }
const quotaBlocked = new Map(); // role -> until ms
const ROLE_ALIASES = {
  '123离线': '123_offline', '123_offline': '123_offline',
  '123转存': '123_transfer', '123_transfer': '123_transfer',
  '115离线': '115_offline', '115_offline': '115_offline',
  '115转存': '115_transfer', '115_transfer': '115_transfer',
  'main': 'main', '资源库小助手': 'main'
};

function normalizeRole(role) {
  const r = String(role || '').trim();
  if (!r) return '';
  return ROLE_ALIASES[r] || r;
}

function loadBots() {
  try {
    const d = JSON.parse(fs.readFileSync(BOTS_FILE, 'utf8'));
    return d && typeof d === 'object' ? d : {};
  } catch (e) { return {}; }
}

function getBot(role) {
  const r = normalizeRole(role);
  if (!r || r === 'main') return null;
  const bots = loadBots();
  const b = bots[r];
  if (!b || !b.appId || !b.secret) return null;
  return Object.assign({ role: r }, b);
}

function hasBot(role) { return !!getBot(role); }

function nextLocalMidnightMs() {
  const d = new Date();
  d.setHours(24, 0, 0, 0);
  return d.getTime();
}

function quotaBlockedUntil(role) {
  const r = normalizeRole(role);
  const until = quotaBlocked.get(r);
  if (!until) return 0;
  if (Date.now() >= until) { quotaBlocked.delete(r); return 0; }
  return until;
}

function noteQuotaError(role, status, text) {
  if (Number(status) !== 400 || !/40034146|每日发送上限/.test(String(text || ''))) return false;
  const r = normalizeRole(role);
  if (!quotaBlocked.has(r)) {
    const until = nextLocalMidnightMs();
    quotaBlocked.set(r, until);
    console.log('[bots] ' + r + ' 主动消息达到单群每日上限，暂停发送至 ' + new Date(until).toLocaleString());
  }
  return true;
}

function request(url, opts, body) {
  return new Promise(function (resolve, reject) {
    let u;
    try { u = new URL(url); } catch (e) { return reject(new Error('bad url')); }
    const req = https.request({
      hostname: u.hostname, path: u.pathname + u.search,
      method: (opts && opts.method) || 'GET',
      headers: (opts && opts.headers) || {}, timeout: (opts && opts.timeout) || 20000
    }, function (res) {
      const chunks = [];
      res.on('data', function (c) { chunks.push(c); });
      res.on('end', function () { resolve({ status: res.statusCode, text: Buffer.concat(chunks).toString('utf8') }); });
    });
    req.on('timeout', function () { req.destroy(new Error('timeout')); });
    req.on('error', reject);
    if (body) req.write(body);
    req.end();
  });
}

async function getToken(bot, force) {
  const role = bot.role;
  const c = tokenCache.get(role);
  if (!force && c && c.token && Date.now() < c.exp - 600000) return c.token;
  const body = JSON.stringify({ appId: String(bot.appId), clientSecret: String(bot.secret) });
  const res = await request('https://bots.qq.com/app/getAppAccessToken', {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, timeout: 20000
  }, body);
  let j;
  try { j = JSON.parse(res.text); } catch (e) { throw new Error('token 返回异常'); }
  if (!j.access_token) throw new Error('获取 access_token 失败：' + (j.message || j.code || ('HTTP ' + res.status)));
  tokenCache.set(role, { token: j.access_token, exp: Date.now() + (Number(j.expires_in) || 7200) * 1000 });
  return j.access_token;
}

async function apiPost(role, bot, pathname, payload, forceToken) {
  let token;
  try { token = await getToken(bot, !!forceToken); } catch (e) { return { status: 0, text: '', err: e.message }; }
  const res = await request(API + pathname, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Authorization': 'QQBot ' + token,
      'Content-Length': Buffer.byteLength(payload)
    }, timeout: 30000
  }, payload);
  if (res.status === 401 || res.status === 499) {
    try { token = await getToken(bot, true); } catch (e) { return res; }
    return request(API + pathname, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Authorization': 'QQBot ' + token,
        'Content-Length': Buffer.byteLength(payload)
      }, timeout: 30000
    }, payload);
  }
  return res;
}

function mask(s) { s = String(s || ''); return s.length <= 6 ? s.replace(/./g, '*') : s.slice(0, 4) + '****' + s.slice(-4); }

async function sendText(role, text) {
  const bot = getBot(role);
  if (!bot) return { sent: 0, reason: 'unknown_bot' };
  const r = bot.role;
  const quotaUntil = quotaBlockedUntil(r);
  if (quotaUntil) return { sent: 0, reason: 'quota', quotaUntil: quotaUntil };
  const gid = String(bot.groupOpenid || '');
  if (!gid) return { sent: 0, reason: 'no_group_openid' };
  let rest = String(text || '');
  if (!rest) return { sent: 0, reason: 'empty' };
  let sent = 0, lastErr = '';
  while (rest.length) {
    const part = rest.length > 900 ? rest.slice(0, 900) : rest;
    rest = rest.length > 900 ? rest.slice(900) : '';
    const res = await apiPost(r, bot, '/v2/groups/' + encodeURIComponent(gid) + '/messages', JSON.stringify({ content: part, msg_type: 0 }), false);
    if (res.status === 200 || res.status === 202) sent++;
    else if (!noteQuotaError(r, res.status, res.text)) { lastErr = 'HTTP ' + res.status + ': ' + String(res.text || res.err || '').slice(0, 120); }
    await new Promise(function (x) { setTimeout(x, 400); });
  }
  if (sent) return { sent: sent };
  return { sent: 0, reason: quotaBlockedUntil(r) ? 'quota' : 'send_failed', err: lastErr };
}

async function sendMarkdown(role, md) {
  const bot = getBot(role);
  if (!bot) return { sent: 0, reason: 'unknown_bot' };
  const r = bot.role;
  const quotaUntil = quotaBlockedUntil(r);
  if (quotaUntil) return { sent: 0, reason: 'quota', quotaUntil: quotaUntil };
  const gid = String(bot.groupOpenid || '');
  if (!gid) return { sent: 0, reason: 'no_group_openid' };
  let rest = String(md || '');
  if (!rest) return { sent: 0, reason: 'empty' };
  const parts = [];
  while (rest.length) {
    if (rest.length <= 2600 || parts.length === 4) { parts.push(rest.slice(0, 2600)); break; }
    let cut = rest.lastIndexOf('\n\n', 2600);
    if (cut < 400) cut = 2600;
    parts.push(rest.slice(0, cut).trim());
    rest = rest.slice(cut).trim();
  }
  let sent = 0, lastErr = '';
  for (const p of parts) {
    const res = await apiPost(r, bot, '/v2/groups/' + encodeURIComponent(gid) + '/messages', JSON.stringify({ msg_type: 2, markdown: { content: p } }), false);
    if (res.status === 200 || res.status === 202) sent++;
    else if (!noteQuotaError(r, res.status, res.text)) { lastErr = 'HTTP ' + res.status + ': ' + String(res.text || res.err || '').slice(0, 120); }
    await new Promise(function (x) { setTimeout(x, 500); });
  }
  if (sent) return { sent: sent };
  return { sent: 0, reason: quotaBlockedUntil(r) ? 'quota' : 'send_failed', err: lastErr };
}

async function uploadImageOnly(role, bot, buf) {
  const gid = String(bot.groupOpenid || '');
  const payload = JSON.stringify({ file_type: 1, srv_send_msg: false, file_data: Buffer.from(buf).toString('base64'), file_name: 'card.jpg' });
  const res = await apiPost(bot.role, bot, '/v2/groups/' + encodeURIComponent(gid) + '/files', payload, false);
  if (res.status !== 200 && res.status !== 202) return { ok: false, status: res.status, err: res.text };
  try { const j = JSON.parse(res.text); return { ok: true, fileInfo: j.file_info || '' }; }
  catch (e) { return { ok: false, status: res.status, err: 'parse' }; }
}

async function sendCombined(role, buf, text) {
  const bot = getBot(role);
  if (!bot) return { ok: false, reason: 'unknown_bot' };
  const r = bot.role;
  const quotaUntil = quotaBlockedUntil(r);
  if (quotaUntil) return { ok: false, reason: 'quota', quotaUntil: quotaUntil };
  const gid = String(bot.groupOpenid || '');
  if (!gid) return { ok: false, reason: 'no_group_openid' };
  if (!buf || !buf.length) return { ok: false, reason: 'empty_image' };
  const up = await uploadImageOnly(r, bot, buf);
  if (!up.ok || !up.fileInfo) {
    if (up.status === 400 && !noteQuotaError(r, up.status, up.err)) { /* keep raw */ }
    return { ok: false, reason: 'upload_failed', err: String(up.err || up.status || '').slice(0, 120) };
  }
  const payload = JSON.stringify({ msg_type: 7, content: String(text || '').slice(0, 800), media: { file_info: up.fileInfo } });
  const res = await apiPost(r, bot, '/v2/groups/' + encodeURIComponent(gid) + '/messages', payload, false);
  if (res.status === 200 || res.status === 202) {
    let message_id = null;
    try { message_id = JSON.parse(res.text).id || null; } catch (e) {}
    return { ok: true, message_id: message_id };
  }
  const quota = noteQuotaError(r, res.status, res.text);
  return { ok: false, status: res.status, reason: quota ? 'quota' : 'send_failed', err: String(res.text || '').slice(0, 120) };
}

function status() {
  const bots = loadBots();
  const out = {};
  for (const [role, b] of Object.entries(bots)) {
    const until = quotaBlockedUntil(role);
    out[role] = {
      name: b.name || role,
      appId: mask(b.appId),
      hasGroupOpenid: !!b.groupOpenid,
      quotaBlocked: until ? { until: until } : null
    };
  }
  return out;
}

function setGroupOpenid(role, openid) {
  const r = normalizeRole(role);
  const bots = loadBots();
  if (!bots[r]) return false;
  bots[r].groupOpenid = String(openid || '').trim();
  const tmp = BOTS_FILE + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(bots, null, 2) + '\n', { mode: 0o600 });
  fs.renameSync(tmp, BOTS_FILE);
  return true;
}

module.exports = {
  normalizeRole, loadBots, getBot, hasBot, groupOpenid: function (role) { const b = getBot(role); return b ? String(b.groupOpenid || '') : ''; },
  quotaBlockedUntil, status, setGroupOpenid,
  sendText, sendMarkdown, sendCombined
};
