/* 123 云盘分享链接解析、查询与转存（QQ 群 123 链接监控 → 官方 QQ 机器人使用）
 *
 * 123 分享链接 → /api/share/get 列出顶层文件 → /api/restful/goapi/v1/file/copy/save
 * 提交保存任务 → 轮询 /api/restful/goapi/v1/file/copy/save/get 直到 status === 2。
 * 目标目录由调用方传入（TTD频道监控 57744923）。
 */
'use strict';

const fs = require('fs');
const path = require('path');
const { execFileSync } = require('child_process');

const API = 'https://api.123278.com';
const TOKEN_FILE = '/vol1/@appshare/fn-deepseek-harness/tgtodrive-site-watcher/123_web_token.json';
const TG_MONITOR_DB = '/vol1/1000/docker/tgtodrive/db/TG_monitor-123.db';
const UA = 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/120 Safari/537.36';
/* 2026-12-23 用户规则：QQ 群 123 分享整包总大小超过 500G 不转存，直接跳过并给出原因。 */
const MAX_SHARE_BYTES = 500 * 1024 * 1024 * 1024;   // 500 GB
function fmtSizeHuman(bytes) {
  const n = Number(bytes || 0);
  if (n >= 1024 * 1024 * 1024 * 1024) return (n / (1024 * 1024 * 1024 * 1024)).toFixed(2) + ' TB';
  if (n >= 1024 * 1024 * 1024) return (n / (1024 * 1024 * 1024)).toFixed(2) + ' GB';
  return (n / (1024 * 1024)).toFixed(0) + ' MB';
}
function skipError(msg, extra) {
  const e = new Error(msg);
  e.skipReason = msg;
  if (extra) Object.assign(e, extra);
  return e;
}

let tokenCache = { token: '', exp: 0 };

function nowIso() { return new Date().toISOString(); }

function jwtExp(token) {
  try {
    const part = String(token || '').split('.')[1] || '';
    const json = Buffer.from(part.replace(/-/g, '+').replace(/_/g, '/'), 'base64').toString('utf8');
    const p = JSON.parse(json);
    return Number(p.exp || 0);
  } catch (e) { return 0; }
}

function readTokenFile() {
  try {
    const d = JSON.parse(fs.readFileSync(TOKEN_FILE, 'utf8'));
    const token = String(d.accessToken || d.token || '');
    return { token, exp: Number(d.exp || 0) || jwtExp(token) };
  } catch (e) { return { token: '', exp: 0 }; }
}

function refreshToken() {
  const code = `import re,json
from tokenapi import P123Client
env=open('/app/db/user.env',encoding='utf-8').read()
def g(k):
    m=re.search('^'+k+'=(.*)$',env,re.M)
    return m.group(1).strip() if m else ''
c=P123Client(g('ENV_123_CLIENT_ID'),g('ENV_123_CLIENT_SECRET'))
print('BEGINRESULT'+json.dumps({'token':c.token}))
`;
  const out = execFileSync('docker', ['exec', 'TgtoDrive', 'python3', '-c', code], {
    timeout: 180000, encoding: 'utf8', maxBuffer: 4 * 1024 * 1024,
  });
  const line = String(out || '').split('\n').filter(l => l.startsWith('BEGINRESULT')).pop() || '';
  if (!line) throw new Error('123 web token 续期失败：TgtoDrive 没有返回 token');
  const token = String(JSON.parse(line.slice('BEGINRESULT'.length)).token || '');
  if (!token) throw new Error('123 web token 续期失败：空 token');
  const exp = jwtExp(token);
  fs.writeFileSync(TOKEN_FILE, JSON.stringify({
    accessToken: token, exp, source: 'TgtoDrive/P123Client', updated_at: nowIso(),
  }, null, 2) + '\n');
  tokenCache = { token, exp };
  return token;
}

function getToken(force) {
  const now = Math.floor(Date.now() / 1000);
  if (!force && tokenCache.token && tokenCache.exp > now + 86400) return tokenCache.token;
  const f = readTokenFile();
  if (f.token && f.exp > now + 86400) {
    tokenCache = f;
    return f.token;
  }
  return refreshToken();
}

function headers(token) {
  return {
    'Authorization': 'Bearer ' + token,
    'platform': 'web',
    'app-version': '3',
    'origin': 'https://yun.123pan.com',
    'referer': 'https://yun.123pan.com/',
    'Content-Type': 'application/json',
    'User-Agent': UA,
  };
}

async function api(method, urlPath, { query, body, timeoutMs = 40000 } = {}) {
  let token = getToken();
  const build = () => {
    let url = API + urlPath;
    if (query) {
      const qs = new URLSearchParams();
      Object.keys(query).forEach(k => { qs.set(k, query[k] == null ? '' : String(query[k])); });
      url += '?' + qs.toString();
    }
    return url;
  };
  let res;
  try {
    res = await fetch(build(), {
      method,
      headers: headers(token),
      body: body == null ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (e) {
    throw new Error('123 API 请求失败：' + (e && e.message ? e.message : e));
  }
  let text = '';
  try { text = await res.text(); } catch (e) { text = ''; }
  if (res.status === 401) {
    token = getToken(true);
    res = await fetch(build(), {
      method,
      headers: headers(token),
      body: body == null ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(timeoutMs),
    });
    try { text = await res.text(); } catch (e) { text = ''; }
  }
  let data;
  try { data = JSON.parse(text); } catch (e) {
    throw new Error('123 API 返回非 JSON（HTTP ' + res.status + '）：' + String(text || '').slice(0, 200));
  }
  if (!res.ok) throw new Error('123 API HTTP ' + res.status + '：' + (data.message || text.slice(0, 200)));
  return data;
}

/* 从消息文本中提取 123 分享链接、分享码、提取码。
 * 返回 [{url, shareKey, pwd}]。 */
function parseLinks(text) {
  const s = String(text || '');
  const re = /https?:\/\/(?:[A-Za-z0-9-]+\.)*(?:123pan\.(?:com|cn)|123684\.com|123865\.com)\/(?:s|123pan)\/[A-Za-z0-9_-]+[^\s"'<>]*/gi;
  const matches = Array.from(s.matchAll(re));
  const out = [];
  const seen = new Set();
  matches.forEach((m, i) => {
    let url = m[0].replace(/[)\]，。；！？]+$/g, '');
    const start = m.index + m[0].length;
    const end = i + 1 < matches.length ? matches[i + 1].index : s.length;
    const km = url.match(/\/(?:s|123pan)\/([A-Za-z0-9_-]+)/i);
    if (!km) return;
    const shareKey = km[1];
    if (seen.has(shareKey)) return;
    seen.add(shareKey);
    let pwd = '';
    const qm = url.match(/[?&](?:pwd|password)=([A-Za-z0-9]+)/i);
    if (qm) pwd = qm[1];
    if (!pwd) {
      const around = s.slice(start, Math.min(s.length, end + 80));
      const pm = around.match(/(?:提取码|访问码|密码|pwd)\s*[:：]?\s*([A-Za-z0-9]{4,8})/i);
      if (pm) pwd = pm[1];
    }
    // share URL 末尾自带 #，避免误导用户/重复处理
    url = url.replace(/#.*$/, '');
    out.push({ url, shareKey, pwd });
  });
  return out;
}

async function getShareInfo(shareKey, pwd, next) {
  const data = await api('GET', '/api/share/get', {
    query: {
      shareKey, parentFileId: 0, limit: 100, next: next == null ? 0 : next,
      Page: 1, orderBy: 'file_name', orderDirection: 'asc', sharePwd: pwd || '',
    },
  });
  if (Number(data.code || 0) !== 0) throw new Error('123 分享解析失败：' + (data.message || data.code));
  return data.data || {};
}

async function saveShare(shareKey, pwd, targetPid) {
  // 获取分享顶层文件（支持分页）
  let all = [];
  let next = 0;
  for (let page = 0; page < 20; page++) {
    const d = await getShareInfo(shareKey, pwd, next);
    const list = d.InfoList || [];
    all = all.concat(list);
    if (!list.length) break;
    if (d.Next == null || String(d.Next) === '-1' || String(d.Next) === String(next)) break;
    next = d.Next;
  }
  if (!all.length) throw new Error('123 分享中没有可转存的文件');
  const title = String(all[0].FileName || shareKey);
  /* 整包体积规则：超过 10T 不转存（用户 2026-12-23 要求） */
  const totalSize = all.reduce((a, f) => a + Number((f && f.Size) || 0), 0);
  if (totalSize > MAX_SHARE_BYTES) {
    throw skipError('分享总大小 ' + fmtSizeHuman(totalSize) + ' 超过 500 GB 上限，已跳过', { totalSize: totalSize, overSize: true });
  }
  const fileList = all.map(f => ({
    fileID: f.FileId, size: f.Size || 0, etag: f.Etag || '', type: f.Type == null ? 0 : f.Type,
    parentFileID: Number(targetPid), fileName: f.FileName || '', driveID: 0,
  }));
  const data = await api('POST', '/api/restful/goapi/v1/file/copy/save', {
    body: {
      fileList, shareKey, sharePwd: pwd || null, currentLevel: 0, superAdmin: null,
    },
    timeoutMs: 60000,
  });
  if (Number(data.code || 0) !== 0) throw new Error('123 转存提交失败：' + (data.message || data.code));
  const taskID = (data.data || {}).taskID;
  if (!taskID) throw new Error('123 转存没有返回任务 ID');
  for (let i = 0; i < 120; i++) {
    await new Promise(r => setTimeout(r, 1000));
    const g = await api('GET', '/api/restful/goapi/v1/file/copy/save/get', { query: { taskID } });
    if (Number(g.code || 0) !== 0) throw new Error('123 转存任务查询失败：' + (g.message || g.code));
    const d = g.data || {};
    const st = Number(d.status);
    if (st === 2) return { ok: true, title, taskID, fileCount: fileList.length };
    if (st !== 0 && st !== 1) throw new Error('123 转存失败：' + (d.reason || d.errorMsg || ('status=' + st)));
  }
  throw new Error('123 转存任务等待超时');
}

/* 该分享码是否已经被 TgtoDrive 的 123 频道监控转存成功（避免 QQ 群同链接重复转存）。 */
function alreadyTransferredByTgto(shareKey) {
  if (!shareKey) return false;
  try {
    const { DatabaseSync } = require('node:sqlite');
    const db = new DatabaseSync(TG_MONITOR_DB, { readOnly: true });
    try {
      const row = db.prepare(
        "SELECT msg_id FROM messages WHERE target_url LIKE ? AND transfer_status LIKE '%成功%' ORDER BY msg_id DESC LIMIT 1"
      ).get('%' + shareKey + '%');
      return !!row;
    } finally { db.close(); }
  } catch (e) { return false; }
}

module.exports = {
  parseLinks, getShareInfo, saveShare, alreadyTransferredByTgto,
  jwtExp, getToken,
};
