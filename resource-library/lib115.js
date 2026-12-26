/* 115 网盘离线转存 + 最新资源自动监控
 *
 * 转存规则（判定顺序 / 跳过与反馈 / 存量库）以 tgtodrive-suite/docs/转存规则.md 为准，改规则同步该文档。
 *
 * 数据流：服务端定时轮询站点「最新资源」列表（getTList）
 *   → 发现新片（首次运行只记基线不转存）
 *   → 取详情种子 → recordMagnetView 拿磁力（用站内账号 token）
 *   → 调 115 官方离线接口 add_task_url 提交到指定文件夹
 *
 * Cookie 与目标文件夹存放在 server-data/115.json（含明文 Cookie，注意保管）。
 * 所有 /api/115/* 接口要求 X-Res-Token，token 只在配置成功时返回给页面一次，
 * 存在浏览器 localStorage —— 别人只有链接没有 token 也调不动。
 */
'use strict';

const fs = require('fs');
const path = require('path');
const https = require('https');
const http = require('http');
const crypto = require('crypto');
const LTMDB = require('./libtmdb.js');   // TMDB 辅助判定（片名年份兜底），失败自动放行
const LRENAME = require('./librename.js'); // 转存后自动规范化命名（片名.年份.SxxExx），供 symedia 刮削
const LDOUBAN = require('./libdouban.js'); // 豆瓣热门片单（只存2026往后热门资源）
const LYK = require('./libyingku.js');    // 联网(TMDB 经影库代理)按上映日期判断，判断转存是否在时间窗内

const UA_PC = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';
const UA_MOB = 'Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130 Mobile Safari/537.36';
const B115 = process.env.B115 || 'https://115.com';      // 测试时可指向 mock
const SITE = process.env.SITE_BASE || 'https://www.0bt0.com';
const APP_ID = '83768d9ad4';
const IDENTITY = '23734adac0301bccdcb107c4aa21f96c';
const DATA_DIR = process.env.SYNC_DIR || path.join(__dirname, 'server-data');
/* 落盘后删除非 mkv/mp4 文件：用户要求暂时关闭（种子阶段 ISO/ts/存量去重仍生效）。
 * 要恢复删除时改为 true 并重启即可。 */
const DELETE_NON_VIDEO = false;
/* 自动改名开关（2026-12-19 用户要求，按目录分流）：
 *  - 资源库转存（115 分享链接转存）：按规则提取片名/年份/集数改名  → RENAME_ON_SHARE=true
 *  - 待归档（磁力离线）：不改名，保留原始文件名                     → RENAME_ON_ARCHIVE=false */
const RENAME_ON_SHARE = true;
const RENAME_ON_ARCHIVE = false;
const CFG_FILE = path.join(DATA_DIR, '115.json');
const MAX_LOG = 200;
const MAX_HASHES = 5000;
const MONTHLY_QUOTA = 5000;   // 磁力离线月度额度（用户账号每月5000次），达到即停止提交
const MONTHLY_WARN = 0.9;     // 用量达90%时告警
const MAX_WATCH_TRIES = 2;    // 单部片最多换源2轮（防额度被无限换源耗光）
const FAIL_BLACKLIST_DAYS = 7; // 失败片黑名单有效期（7天内不再提交/换源同片）
const FAIL_LIMIT = 3;          // 同一片累计失败达N次即拉黑
const MAX_SEEN = 800;
const MAX_WATCH = 400;   // 离线降级观察表上限

let cfg = null;
let timer = null;
let running = false;
let quotaLeft = null;   // 115 云下载真实剩余配额（每轮 tick 开始时查询；null=未知）

/* ---------------- 存量资源去重指纹库 ----------------
 * 来源：12月1日前 115 存量目录树（40.7万视频文件），按「片名|年份|SxxExx」建指纹。
 * 转存时逐文件比对：命中的集数跳过（库里已有），未命中的新集数放行。
 * 懒加载：首次调用时才读盘，避免启动开销。 */
const STOCK_FILE = path.join(DATA_DIR, 'stock-fingerprints.json');
/* 旧库存量（旧目录树导出）：新树优先、旧库兜底（2026-12-25 用户要求）——
 * 新树（影库目录树）里查不到时再查旧库；两库并集去重，日志分别计数。 */
const LEGACY_STOCK_FILE = path.join(DATA_DIR, 'stock-fingerprints-legacy.json');
/* 片级存量（来自115目录树）：判断「这部片是否已在网盘」——用于去重优先规则：
 * 库里已有的片 → 正常执行365天时间窗；库里没有的新片 → 豁免365天时间窗。
 * 只存归一化片名，不存年份，判断更宽松（宁可当已有，不轻易豁免）。 */
const FILM_STOCK_FILE = path.join(DATA_DIR, '115片级存量.json');
const LEGACY_FILM_STOCK_FILE = path.join(DATA_DIR, '115片级存量-legacy.json');
/* 本地增量存量：每次转存/离线成功后实时写入，和目录树存量一起作为去重基准，
 * 解决目录树两次导出之间新保存资源被重复保存的问题。 */
const LOCAL_STOCK_FILE = path.join(DATA_DIR, '本地增量存量.json');
/* 读取本地增量存量（与目录树存量合并）：{ films:[片名norm], fps:[指纹] } */
function loadLocalStock() {
  try {
    const o = JSON.parse(fs.readFileSync(LOCAL_STOCK_FILE, 'utf8'));
    return { films: new Set((o.films || []).map(String)), fps: new Set((o.fps || []).map(String)) };
  } catch (e) { return { films: new Set(), fps: new Set() }; }
}
let filmStock = null;
function loadFilmStock() {
  if (filmStock) return filmStock;
  filmStock = new Set();
  let nNew = 0, nOld = 0;
  try {
    const arr = JSON.parse(fs.readFileSync(FILM_STOCK_FILE, 'utf8'));
    (arr || []).forEach(function (x) { if (x && x.t) { filmStock.add(String(x.t).toLowerCase()); nNew++; } });
  } catch (e) { filmStock = new Set(); }
  /* 旧库兜底：新树没有的片名再查旧库 */
  try {
    const arr = JSON.parse(fs.readFileSync(LEGACY_FILM_STOCK_FILE, 'utf8'));
    (arr || []).forEach(function (x) { if (x && x.t) { filmStock.add(String(x.t).toLowerCase()); nOld++; } });
  } catch (e) {}
  // 合并本地增量（本次会话新保存的）
  loadLocalStock().films.forEach(function (t) { filmStock.add(t.toLowerCase()); });
  log('info', '片级存量已加载：新树 ' + nNew + ' + 旧库兜底 ' + nOld + ' + 本地增量 = ' + filmStock.size + ' 条', '');
  return filmStock;
}
/* 判断分享标题里的片名是否在115存量里（片级）。
 * 归一化：去技术标记/年份/集号/括号，只留片名主体，与片级存量集合比对。
 * 命中（库里已有这部片）→ 返回 true（正常执行365天）；未命中 → false（豁免365天）。
 * 取不到片名时保守返回 true（当已有，不轻易豁免）。 */
/* 片名归一化（片级存量/增量共用）：去广告标签/年份/集号/技术标记，只留片名主体 */
function filmNorm(title) {
  let base = String(title || '').split('/').pop().trim();
  base = base.replace(/\[[^\]]*\]/g, ' ').replace(/【[^】]*】/g, ' ').replace(/《[^》]*》/g, ' ')
             .replace(/\([^)]*\)/g, ' ').replace(/（[^）]*）/g, ' ').replace(/\{[^}]*\}/g, ' ');
  base = base.replace(/\b(19[6-9]\d|20[0-4]\d)\b/g, ' ');
  base = base.replace(/\bS\d{1,2}\s*E\d{1,3}\b/gi, ' ');
  base = base.replace(/第\s*\d+\s*[集话期季部]/g, ' ');
  base = base.replace(/全\s*\d+\s*[集期]/g, ' ');
  base = base.replace(/\b(2160|1080|720|480)p\b/gi, ' ');
  base = base.replace(/\b\d+fps\b/gi, ' ');
  return base.replace(/[\s._\-—·,，:：;；!！?？'"“”]+/g, '').toLowerCase();
}
/* 片级精确命中（方案 3）：只用归一化片名精确匹配，不做前缀包含，避免「潜伏」误杀「潜伏6」。
 * 用于电影：整部已在网盘 → 直接跳过，不管版本，省磁力配额。 */
function filmExactInStock(title) {
  const set = loadFilmStock();
  if (!set.size) return false;   // 库没加载成功 → 不拦截
  const norm = filmNorm(title);
  if (!norm || norm.length < 2) return false;
  return set.has(norm.toLowerCase());
}

function isFilmInStock(title) {
  const set = loadFilmStock();
  if (!set.size) return true;   // 存量库没加载成功 → 保守不豁免
  const norm = filmNorm(title);
  if (!norm) return true;
  if (set.has(norm)) return true;
  // 片名互相包含（容忍副标题/季差异）：仅在片名足够长时判断，避免单字误命中
  if (norm.length >= 4) {
    const probe = norm.slice(0, 8);
    for (const v of set) {
      if (v.length >= 4 && (v.indexOf(probe) === 0 || probe.indexOf(v) === 0)) return true;
    }
  }
  return false;
}

/* ---------------- 网盘实时目录索引（方案 2） ----------------
 * 每轮 tick 拉一次「云下载 / 最近接收 / 资源库转存 / 待归档」的真实文件名（深度 2，上限 800），
 * 生成指纹候选集缓存 10 分钟。比存量刷新更及时：刚转存进网盘的东西立刻能被磁力监控看见，
 * 从而不再重复离线、不浪费磁力配额。 */
let diskIndex = { set: new Set(), at: 0, dirs: 0, files: 0 };
const DISK_INDEX_TTL = 10 * 60 * 1000;
const DISK_INDEX_MAX = 3000;

function diskIndexHit(name) {
  if (!diskIndex.set.size) return false;
  const cands = stockFingerprintCandidates(name);
  for (let i = 0; i < cands.length; i++) { if (diskIndex.set.has(cands[i])) return true; }
  return false;
}

/* 只收每个目标目录的“第一层”名字（子目录名 + 直接文件名）。
 * 云下载/待归档里每个种子就是一个子目录，目录名即种子名，足够用于匹配；不再递归（避免 3000 上限被个别目录吃光）。 */
async function collectDiskNames(pid, out) {
  let dirs = [], files = [];
  try { dirs = await dirList(pid); } catch (e) { dirs = []; }
  try { files = await listTargetFiles(pid); } catch (e) { files = []; }
  for (const f of files) { if (out.length >= DISK_INDEX_MAX) break; out.push(String(f.name || '')); }
  for (const d of dirs) { if (out.length >= DISK_INDEX_MAX) break; out.push(String(d.name || '')); }
}

async function refreshDiskIndex(force) {
  if (!cfg || !cfg.cookie) return diskIndex;
  if (!force && diskIndex.at && (Date.now() - diskIndex.at) < DISK_INDEX_TTL) return diskIndex;
  const names = [];
  try {
    const root = await dirList(0);
    const want = ['云下载', '最近接收', '资源库转存', '待归档'];
    const targets = [];
    root.forEach(function (x) { if (want.indexOf(String(x.name || '').trim()) >= 0) targets.push(String(x.id)); });
    if (cfg.pid && targets.indexOf(String(cfg.pid)) < 0) targets.push(String(cfg.pid));
    if (cfg.sharePid && targets.indexOf(String(cfg.sharePid)) < 0) targets.push(String(cfg.sharePid));
    for (const pid of targets) await collectDiskNames(pid, names);
  } catch (e) {
    log('warn', '网盘目录索引刷新失败（本轮沿用旧缓存）：' + e.message, '');
  }
  const set = new Set();
  names.forEach(function (nm) { stockFingerprintCandidates(nm).forEach(function (c) { set.add(c); }); });
  diskIndex = { set: set, at: Date.now(), dirs: 0, files: names.length };
  if (names.length) log('info', '网盘目录索引已刷新：' + names.length + ' 项 → ' + set.size + ' 条指纹（用于避免重复离线）', '');
  return diskIndex;
}

let stockSet = null;
function loadStock() {
  if (stockSet) return stockSet;
  stockSet = new Set();
  let nNew = 0, nOld = 0;
  try {
    const arr = JSON.parse(fs.readFileSync(STOCK_FILE, 'utf8'));
    (arr || []).forEach(function (f) { stockSet.add(f); nNew++; });
  } catch (e) { log('warn', '存量指纹库加载失败（去重关闭）：' + e.message, ''); }
  /* 旧库兜底：新树没有的指纹再查旧库 */
  try {
    const arr = JSON.parse(fs.readFileSync(LEGACY_STOCK_FILE, 'utf8'));
    (arr || []).forEach(function (f) { stockSet.add(f); nOld++; });
  } catch (e) {}
  // 合并本地增量指纹
  loadLocalStock().fps.forEach(function (f) { stockSet.add(f); });
  log('info', '存量去重指纹库已加载：新树 ' + nNew + ' + 旧库兜底 ' + nOld + ' + 本地增量 = ' + stockSet.size + ' 条', '');
  return stockSet;
}

/* 保存成功后把资源登记到本地增量存量（片级 + 文件指纹级），并同步内存，供后续去重立即生效。
 * title: 片名/分享标题；files: 实际保存的文件（含 name），可为空（仅登记片级）。 */
function addToLocalStock(title, files, silent) {
  const norm = filmNorm(title);
  if (!norm) return;
  const cur = loadLocalStock();
  cur.films.add(norm);
  const added = [];
  (files || []).forEach(function (f) {
    const nm = String(f && f.name || '');
    stockFingerprintCandidates(nm).forEach(function (fp) {
      if (!cur.fps.has(fp)) { cur.fps.add(fp); added.push(fp); }
    });
  });
  try {
    fs.writeFileSync(LOCAL_STOCK_FILE, JSON.stringify({ films: Array.from(cur.films), fps: Array.from(cur.fps), at: Date.now() }));
  } catch (e) { log('warn', '本地增量存量写入失败：' + e.message, ''); return; }
  // 同步内存 Set（若已加载），立即生效
  if (filmStock) filmStock.add(norm.toLowerCase());
  if (stockSet) added.forEach(function (f) { stockSet.add(f); });
  if (!silent) log('info', '本地增量存量已更新：' + norm + '（+' + (files || []).length + ' 文件）', String(title).slice(0, 40));
  return added;
}

/* 从本地增量存量撤销指纹（离线最终失败时调用，避免误登记的“已有”挡住重试）。
 * 只撤文件指纹，不动片级 films（同片其他集可能已成功）。 */
function removeFromLocalStock(title, files) {
  const cur = loadLocalStock();
  const removed = [];
  (files || []).forEach(function (f) {
    stockFingerprintCandidates(String(f && f.name || '')).forEach(function (fp) {
      if (cur.fps.delete(fp)) removed.push(fp);
    });
  });
  if (!removed.length) return 0;
  try {
    fs.writeFileSync(LOCAL_STOCK_FILE, JSON.stringify({ films: Array.from(cur.films), fps: Array.from(cur.fps), at: Date.now() }));
  } catch (e) { log('warn', '本地增量存量撤销写入失败：' + e.message, ''); return 0; }
  if (stockSet) removed.forEach(function (f) { stockSet.delete(f); });
  log('warn', '已从本地增量存量撤销 ' + removed.length + ' 个指纹（离线失败，允许重试）', String(title || '').slice(0, 40));
  return removed.length;
}
/* 罗马数字归一化：Unicode 罗马数字 Ⅰ-Ⅻ → 小写字母（Ⅱ→ii），
 * 解决库里「斗罗大陆ⅱ」与文件名「斗罗大陆II」匹配不上的问题。 */
function normalizeRoman(s) {
  const map = { 'Ⅰ': 'i', 'Ⅱ': 'ii', 'Ⅲ': 'iii', 'Ⅳ': 'iv', 'Ⅴ': 'v', 'Ⅵ': 'vi',
                'Ⅶ': 'vii', 'Ⅷ': 'viii', 'Ⅸ': 'ix', 'Ⅹ': 'x', 'Ⅺ': 'xi', 'Ⅻ': 'xii',
                'ⅰ': 'i', 'ⅱ': 'ii', 'ⅲ': 'iii', 'ⅳ': 'iv', 'ⅴ': 'v', 'ⅵ': 'vi',
                'ⅶ': 'vii', 'ⅷ': 'viii', 'ⅸ': 'ix', 'ⅹ': 'x', 'ⅺ': 'xi', 'ⅻ': 'xii' };
  return String(s || '').replace(/[Ⅰ-Ⅻⅰ-ⅻ]/g, function (c) { return map[c] || c; });
}
/* 与 Python 提取脚本一致的指纹生成：片名|年份|SxxExx（电影为 MOVIE） */
/* 与目录树 build-stock-from-tree.js 的 norm() 完全一致的片名清洗——
 * 关键：删掉方括号/书名号/圆括号及其【内容】（字幕组标记、双语别名、特效字幕等），
 * 否则「野兽之心[中文字幕+特效字幕].Heart.of.the.Beast.2026」会生成超长片名匹配不上存量的「野兽之心」。 */
function stockNorm(title) {
  let b = String(title || '').split('/').pop().trim();
  /* 方括号处理：目录树片名都是干净的（无方括号）。分享标题里的方括号可能是广告标签（[豆瓣6.8分]）
   * 也可能是真片名（[蜘蛛侠·崭新之日].Spider-Man...）。若去掉方括号后整串没有中文片名，
   * 而方括号内有中文（且不含 www/字幕组等广告特征），则把方括号内容保留作为片名主体。 */
  const brackets = b.match(/[\[【《][^\]】》]*[\]】》]/g) || [];
  const stripped = b.replace(/[\[【《][^\]】》]*[\]】》]/g, ' ');
  const hasChineseOutside = /[\u4e00-\u9fa5]{2,}/.test(stripped);
  if (!hasChineseOutside && brackets.length) {
    for (const br of brackets) {
      const inner = br.replace(/^[\[【《]|[\]】》]$/g, '');
      if (/[\u4e00-\u9fa5]{2,}/.test(inner) && !/www|http|豆瓣|字幕|\.com|小组|制作|发布|访问|高清|影视/i.test(inner)) {
        b = inner + ' ' + stripped;   // 保留真片名（放最前），其余照常清洗
        break;
      }
    }
  }
  b = b.replace(/\[[^\]]*\]/g, ' ').replace(/【[^】]*】/g, ' ').replace(/《[^》]*》/g, ' ')
       .replace(/\([^)]*\)/g, ' ').replace(/（[^）]*）/g, ' ').replace(/\{[^\}]*\}/g, ' ');
  b = b.replace(/\b(19[6-9]\d|20[0-4]\d)\b/g, ' ');
  b = b.replace(/\bS\d{1,2}\s*E\d{1,3}\b/gi, ' ');
  b = b.replace(/第\s*\d+\s*[集话期季部]/g, ' ');
  b = b.replace(/全\s*\d+\s*[集期]/g, ' ');
  b = b.replace(/\b(2160|1080|720|480)p\b/gi, ' ');
  b = b.replace(/\b\d+fps\b/gi, ' ');
  return b.replace(/[\s._\-—·,，:：;；!！?？'"“”]+/g, '').toLowerCase();
}

function stockFingerprint(name) {
  let base = String(name || '').split('/').pop().trim();
  base = base.replace(/\.[a-z0-9]{2,4}$/i, '');
  /* 年份选取：文件名里可能有多个 4 位数字（如开头的序号“1972 渚之萤火.2025...”）。
   * 逐个尝试，取「切出来片名非空」的第一个年份；年份前残留的括号（“海盗夺金冠 (1986)”）要剥掉。 */
  const reY = /\b(19[6-9]\d|20[0-4]\d)\b/g;
  let ym = null, mm;
  while ((mm = reY.exec(base))) {
    const head = base.slice(0, mm.index).replace(/[\s()（）\[\]【】《》]+$/, '');
    if (stockNorm(head)) { ym = mm; break; }
  }
  if (!ym) return null;
  const year = ym[1];
  let se = 'MOVIE';
  const m = base.match(/\bS(\d{1,2})\s*E(\d{1,3})\b/i);
  if (m) se = 'S' + String(parseInt(m[1], 10)).padStart(2, '0') + 'E' + String(parseInt(m[2], 10)).padStart(3, '0');   // 目录树指纹库用 E3位（S01E001）
  else {
    const m2 = base.match(/第\s*(\d{1,3})\s*集/);
    if (m2) se = 'E' + String(parseInt(m2[1], 10)).padStart(3, '0');   // E3位，与目录树一致
  }
  // 用与目录树一致的 norm 清洗片名：先截到年份之前（年份后的分辨率/编码/字幕组等不是片名），再清洗主体
  const head = base.slice(0, ym.index).replace(/[\s()（）\[\]【】《》]+$/, '');
  let title = stockNorm(head);
  title = normalizeRoman(title);   // 罗马数字归一化：ⅱ→ii
  if (!title) return null;
  return title + '|' + year + '|' + se;
}

/* 存量指纹命中判断：生成多个候选指纹，任一命中即算已有。
 * 候选①：完整 norm 片名（与原逻辑一致）
 * 候选②：开头中文片名主体——应对「野兽之心[中文字幕].Heart.of.the.Beast.2026」这种
 *         中文名后跟英文别名的情况，存量的干净片名是「野兽之心」。 */
/* 生成一组等价指纹（解决三类历史不一致，任一命中即算“网盘已有”，从而不浪费磁力配额）：
 *  1) 季号有无：磁力种子常写「第21集」（无季号），转存后文件名是 S01E021；
 *  2) 补零位数：S01E021 / S01E21 / E021 / E21 四种写法在库里都出现过；
 *  3) 片名长短：英文原名清洗后的长片名 与 开头中文主体 两种。
 * 电影固定 MOVIE。 */
function stockFingerprintCandidates(name) {
  const main = stockFingerprint(name);
  if (!main) return [];
  const parts = main.split('|');
  if (parts.length !== 3) return [main];
  const title = parts[0], year = parts[1], se = parts[2];
  const titles = [title];
  const zh = title.match(/^[\u4e00-\u9fa5]{2,}/);
  if (zh && zh[0] !== title) titles.push(zh[0]);
  const ses = [se];
  let m;
  if ((m = /^S(\d{1,2})E(\d{1,3})$/.exec(se))) {
    const sN = parseInt(m[1], 10), eN = parseInt(m[2], 10);
    ses.push('E' + String(eN).padStart(3, '0'), 'E' + eN,
             'S' + sN + 'E' + eN, 'S' + String(sN).padStart(2, '0') + 'E' + eN);
  } else if ((m = /^E(\d{1,3})$/.exec(se))) {
    const eN = parseInt(m[1], 10);
    ses.push('S01E' + String(eN).padStart(3, '0'), 'S1E' + eN,
             'E' + String(eN).padStart(3, '0'), 'E' + eN);
  }
  const out = new Set([main]);
  titles.forEach(function (t) { ses.forEach(function (x) { out.add(t + '|' + year + '|' + x); }); });
  return Array.from(out);
}

/* 影库片名→年份映射（来自影库目录树「片名 (年份) {tmdb-xxx}」）：频道分享的文件名常常没有年份，
 * 用映射补年份生成等价指纹，才能和存量比对（2026-12-25 新增）。 */
let stockYears = null;
function loadStockYears() {
  if (stockYears) return stockYears;
  stockYears = {};
  try {
    stockYears = JSON.parse(fs.readFileSync(path.join(DATA_DIR, '影库片名年份.json'), 'utf8')) || {};
  } catch (e) { stockYears = {}; }
  return stockYears;
}

/* 无年份文件名：拆出片名 + 集号，用影库映射里的年份生成等价指纹候选 */
function stockFingerprintNoYearCandidates(name) {
  const map = loadStockYears();
  if (!map || !Object.keys(map).length) return [];
  let base = String(name || '').split('/').pop().trim().replace(/\.[a-z0-9]{2,4}$/i, '');
  let se = 'MOVIE', head = base;
  const m = base.match(/\bS(\d{1,2})\s*E(\d{1,3})\b/i);
  if (m) {
    se = 'S' + String(parseInt(m[1], 10)).padStart(2, '0') + 'E' + String(parseInt(m[2], 10)).padStart(3, '0');
    head = base.slice(0, m.index);
  } else {
    const m2 = base.match(/第\s*(\d{1,3})\s*集/);
    if (m2) { se = 'E' + String(parseInt(m2[1], 10)).padStart(3, '0'); head = base.slice(0, m2.index); }
  }
  const title = normalizeRoman(stockNorm(head));
  if (!title) return [];
  const years = map[title] || [];
  if (!years.length) return [];
  const out = new Set();
  years.forEach(function (y) {
    out.add(title + '|' + y + '|' + se);
    const ses = [se];
    let mm;
    if ((mm = /^S(\d{1,2})E(\d{1,3})$/.exec(se))) {
      const sN = parseInt(mm[1], 10), eN = parseInt(mm[2], 10);
      ses.push('E' + String(eN).padStart(3, '0'), 'E' + eN, 'S' + sN + 'E' + eN, 'S' + String(sN).padStart(2, '0') + 'E' + eN);
    } else if ((mm = /^E(\d{1,3})$/.exec(se))) {
      const eN = parseInt(mm[1], 10);
      ses.push('S01E' + String(eN).padStart(3, '0'), 'S1E' + eN, 'E' + String(eN).padStart(3, '0'), 'E' + eN);
    }
    const titles = [title];
    const zh = title.match(/^[\u4e00-\u9fa5]{2,}/);
    if (zh && zh[0] !== title) titles.push(zh[0]);
    titles.forEach(function (t) { ses.forEach(function (x) { out.add(t + '|' + y + '|' + x); }); });
  });
  return Array.from(out);
}

function stockFingerprintHit(name, stock) {
  if (!stock || !stock.size) return false;
  const cands = stockFingerprintCandidates(name);
  for (let i = 0; i < cands.length; i++) { if (stock.has(cands[i])) return true; }
  /* 文件名没有年份 / 年份对不上时，用影库片名→年份映射补一次 */
  const loose = stockFingerprintNoYearCandidates(name);
  for (let i = 0; i < loose.length; i++) { if (stock.has(loose[i])) return true; }
  return false;
}

/* ---------------- 存取 ---------------- */

function load() {
  try { cfg = JSON.parse(fs.readFileSync(CFG_FILE, 'utf8')); } catch (e) { cfg = null; }
  if (!cfg) cfg = {};
  cfg.cookie = cfg.cookie || '';
  cfg.pid = String(cfg.pid || '0');                // 磁力离线目标目录（待归档）
  cfg.sharePid = String(cfg.sharePid || '');       // 115 分享链接转存目标目录（用户要求 2026-12-19 与离线分开）
  cfg.shareFolder = String(cfg.shareFolder || ''); // 分享转存目录名（仅用于展示）                // 目录 ID 是 19 位大数，必须保持字符串（Number 会精度丢失）
  cfg.folder = cfg.folder || '';
  cfg.token = cfg.token || '';
  cfg.user = cfg.user || null;
  cfg.siteToken = cfg.siteToken || '';
  cfg.siteUid = cfg.siteUid || '';
  cfg.seen = cfg.seen || {};
  cfg.hashes = cfg.hashes || {};
  cfg.log = cfg.log || [];
  cfg.retry = cfg.retry || [];
  cfg.watch = cfg.watch || {};    // 离线降级观察表：key = code|集号
  cfg.pendingTitles = cfg.pendingTitles || {};   // 因“每部每轮最多提交 N 个”而排队续跑的片：code -> {title, at, tries}
  cfg.seenEzt = cfg.seenEzt || {};               // 作品已处理到的资源行时间（ezt）：用于发现已处理作品的新集
  cfg.doneCov = cfg.doneCov || {};               // 作品已提交过的集覆盖：code -> { ranges:[[season,from,to]], keys:[...], all:[season] }
  /* 一次性迁移：老数据只有 seen（按作品永久去重），没有 seenEzt。
   * 用当前时间作为基线，避免升级后把列表里所有已处理作品都当成“有更新”重新扫一遍。 */
  if (!cfg.seenEztMigrated) {
    const _nowS = Math.floor(Date.now() / 1000);
    Object.keys(cfg.seen).forEach(function (k) { if (cfg.seenEzt[k] == null) cfg.seenEzt[k] = _nowS; });
    cfg.seenEztMigrated = true;
  }
  cfg.monitor = Object.assign({ on: false, branches: [1], everyMin: 10, maxPerRun: 5, seeds: 'first', seeded: false, watchOn: true, watchMin: 60, releaseDays: 365, maxEpisodesPerTitle: 3, maxScanPages: 6, contentReleaseDays: 180, animeAirDays: 30, onlyTodayUpdates: true, skipJapaneseAnime: true, requireNewFlag: false, blockMovieIfInStock: true, minSeedMB: 500 }, cfg.monitor || {});
  delete cfg.monitor.minContentYear;   // 已废弃：改为上映日期窗口 contentReleaseDays
  /* 月度额度同步：用 hashes 里本月的时间戳校正计数，避免计数落后而超额。
   * 取 max(已记录, 实际) —— quotaInc 累加值不会倒退，兼容历史数据。 */
  cfg.monthlyQuota = cfg.monthlyQuota || {};
  try {
    const mk = monthKey();
    const d = new Date(); const mStart = new Date(d.getFullYear(), d.getMonth(), 1).getTime();
    let actual = 0;
    for (const t of Object.values(cfg.hashes)) { if (Number(t) >= mStart) actual++; }
    const rec = cfg.monthlyQuota[mk];
    if (!rec || (rec.count || 0) < actual) {
      cfg.monthlyQuota[mk] = { count: actual, warned: rec ? rec.warned : (actual >= MONTHLY_QUOTA * MONTHLY_WARN), exhausted: actual >= MONTHLY_QUOTA };
      saveSoon();   // 同步后立即落盘，确保额度基数持久化
    }
  } catch (e) {}
}

function save() {
  /* 原子写：写一半被 kill 不会留下截断的 JSON（截断会导致 load 失败、配置静默清空） */
  try {
    const tmp = CFG_FILE + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(cfg));
    fs.renameSync(tmp, CFG_FILE);
  } catch (e) { /* 忽略 */ }
}

let saveTimer = null;
function saveSoon() {
  /* 日志用延迟合并写：高频 log 不必每次全量落盘（500ms 内合并） */
  if (saveTimer) return;
  saveTimer = setTimeout(function () { saveTimer = null; save(); }, 500);
}

function log(type, msg, title) {
  cfg.log.unshift({ at: Date.now(), type: type, msg: String(msg).slice(0, 300), title: title ? String(title).slice(0, 80) : '' });
  if (cfg.log.length > MAX_LOG) cfg.log.length = MAX_LOG;
  saveSoon();
}

/* 事件回调（server.js 注入 → QQ 机器人主动汇报到群） */
let notifyFn = null;
function setNotify(fn) { notifyFn = fn; }
function notify(type, data) {
  try { if (notifyFn) notifyFn(type, data || {}); } catch (e) { /* 通知不影响主流程 */ }
}

function token() { return cfg.token; }

function siteTokenExp() {
  try {
    const p = JSON.parse(Buffer.from(cfg.siteToken.split('.')[1] || '', 'base64').toString('utf8'));
    return Number(p.exp) || 0;
  } catch (e) { return 0; }
}

/* ---------------- HTTP 基础 ---------------- */

function raw(url, opts) {
  opts = opts || {};
  return new Promise(function (resolve, reject) {
    let u;
    try { u = new URL(url); } catch (e) { reject(new Error('bad url')); return; }
    const mod = u.protocol === 'https:' ? https : http;
    const headers = Object.assign({ 'Accept': 'application/json, text/plain, */*' }, opts.headers || {});
    const r = mod.request(u, { method: opts.method || 'GET', headers: headers, timeout: 20000 }, function (res) {
      const chunks = [];
      res.on('data', function (c) { chunks.push(c); });
      res.on('end', function () { resolve({ status: res.statusCode, text: Buffer.concat(chunks).toString('utf8') }); });
    });
    r.on('timeout', function () { r.destroy(new Error('请求超时')); });
    r.on('error', reject);
    if (opts.body) r.write(opts.body);
    r.end();
  });
}

function parseJson(text) {
  /* 115 的 cid/fid 是 19 位长整数，超出 JS Number 安全范围：
   * 先把 16 位以上的整数字面量套上引号按字符串解析，避免精度丢失（cid 尾部被改写导致落错目录） */
  return JSON.parse(String(text).replace(/^\uFEFF/, '').trim()
    .replace(/([:\[,\s-])(\d{16,})(?=[,\]\}])/g, '$1"$2"'));
}

/* 115 离线接口（网页版 lixian） */
async function api115(pathname, query, form) {
  if (!cfg.cookie) throw new Error('还没有配置 115 Cookie');
  const q = new URLSearchParams(query || {});
  q.set('_', String(Date.now()));
  const url = B115 + pathname + '?' + q.toString();
  const headers = { 'Referer': B115 + '/web/lixian/', 'Cookie': cfg.cookie, 'User-Agent': UA_PC };
  let res;
  if (form) {
    headers['Content-Type'] = 'application/x-www-form-urlencoded';
    res = await raw(url, { method: 'POST', headers: headers, body: new URLSearchParams(form).toString() });
  } else {
    res = await raw(url, { headers: headers });
  }
  if (res.status !== 200) throw new Error('115 接口 HTTP ' + res.status);
  let j;
  try { j = parseJson(res.text); } catch (e) {
    throw new Error('115 返回异常（Cookie 很可能已失效，请重新配置）');
  }
  return j;
}

/* 站点接口（与网页版 app 同一套 app_id/identity，token 可被页面自动续期） */
async function siteApi(pathname) {
  const sep = pathname.indexOf('?') >= 0 ? '&' : '?';
  let url = SITE + pathname + sep + 'app_id=' + APP_ID + '&identity=' + IDENTITY;
  if (cfg.siteToken) url += '&access_token=' + encodeURIComponent(cfg.siteToken);
  const res = await raw(url, { headers: { 'Referer': SITE + '/', 'User-Agent': UA_MOB } });
  if (res.status !== 200) throw new Error('站点接口 HTTP ' + res.status);
  const j = parseJson(res.text);
  if (j && j.message && /token|登录/i.test(String(j.message))) {
    throw new Error('站点登录已失效，打开一次网页版即可自动续期');
  }
  return j;
}

/* 站点 POST（观看验证用） */
async function siteApiPost(pathname, body) {
  const sep = pathname.indexOf('?') >= 0 ? '&' : '?';
  let url = SITE + pathname + sep + 'app_id=' + APP_ID + '&identity=' + IDENTITY;
  if (cfg.siteToken) url += '&access_token=' + encodeURIComponent(cfg.siteToken);
  const res = await raw(url, {
    method: 'POST',
    headers: { 'Referer': SITE + '/', 'User-Agent': UA_MOB, 'Content-Type': 'application/json' },
    body: JSON.stringify(body || {})
  });
  if (res.status !== 200) throw new Error('站点接口 HTTP ' + res.status);
  return parseJson(res.text);
}

/* ---------------- 站点自动登录（token 续期） ----------------
 * 三层保障：1) 服务端 OCR 自动登录（尽力）
 *           2) 用户打开页面时填一次算式验证码（页面 ensureLogin 引导）
 *           3) AI 兜底：ai-captcha 拉图 → AI 看图算答案 → ai-login 提交
 * 内置账号与页面 js/config.js 相同（XOR 混淆还原）。 */
/* 账号密码不内置在代码里：由 tools/set-account.js 写入 js/config.js，
 * 服务端每次登录现读该文件（填完账号立即生效，无需重启）。 */
function accPair() {
  try {
    const t = fs.readFileSync(path.join(__dirname, 'js', 'config.js'), 'utf8');
    const acc = (/'?account'?\s*:\s*'([^']*)'/.exec(t) || ['', ''])[1];
    const sec = (/'?secret'?\s*:\s*'([^']*)'/.exec(t) || ['', ''])[1];
    const key = (/'?secretKey'?\s*:\s*(0x[0-9a-fA-F]+|\d+)/.exec(t) || ['', '90'])[1];
    const k = Number(key) || 0x5a;
    if (!acc || !sec) return null;
    const raw = Buffer.from(sec, 'base64').toString('binary');
    let pass = '';
    for (let i = 0; i < raw.length; i++) pass += String.fromCharCode(raw.charCodeAt(i) ^ k);
    return { acc: acc, pass: pass };
  } catch (e) { return null; }
}

/* 从站点拉一张登录算式验证码 → { key, imgBuffer, mime } */
async function fetchLoginCaptcha() {
  const r = await raw(SITE + '/prod/api/v1/getCaptcha?app_id=' + APP_ID + '&identity=' + IDENTITY + '&_=' + Date.now(),
    { headers: { Referer: SITE + '/', 'User-Agent': UA_MOB } });
  const j = parseJson(r.text);
  if (!j || !j.data || !j.data.img) throw new Error('验证码获取失败');
  const m = /^data:image\/(\w+);base64,(.+)$/.exec(j.data.img);
  if (!m) throw new Error('验证码图片格式异常');
  return { key: String(j.data.key || ''), img: Buffer.from(m[2], 'base64'), mime: m[1] };
}

/* 提交登录：code 为算式答案 → 成功返回 access_token 并写入 cfg */
async function loginSite(key, code) {
  const pair = accPair();
  if (!pair) return { ok: false, error: '未配置站点账号（用 tools/set-account.js 配置后重试）' };
  const q = '/prod/api/v1/login?app_id=' + APP_ID + '&identity=' + IDENTITY +
    '&code=' + encodeURIComponent(String(code)) +
    '&key=' + encodeURIComponent(String(key)) +
    '&username=' + encodeURIComponent(pair.acc) +
    '&password=' + encodeURIComponent(pair.pass) +
    '&_=' + Date.now();
  const r = await raw(SITE + q, { headers: { Referer: SITE + '/', 'User-Agent': UA_MOB } });
  let j;
  try { j = parseJson(r.text); } catch (e) { throw new Error('登录返回异常'); }
  if (j && j.success && j.data && j.data.access_token) {
    setSiteToken(j.data.access_token);
    log('info', '站点登录态已续期（新 token ' + new Date(siteTokenExp() * 1000).toLocaleString('zh', { hour12: false }) + ' 到期）');
    return { ok: true, exp: siteTokenExp() };
  }
  const msg = (j && (j.message || j.msg)) || '登录失败';
  return { ok: false, error: String(msg).slice(0, 100) };
}

/* OCR 自动登录：拉码 → libeq 识别算式 → 登录；最多 4 次 */
/* AI 视觉兜底：OCR 识别不出时，把验证码图丢给视觉模型算答案
 * 网关/密钥/模型可用环境变量覆盖：
 *   AI_GATEWAY_URL（默认本机 DSH 网关）
 *   AI_GATEWAY_KEY
 *   AI_VISION_MODEL
 * 返回 null 表示不可用或失败，不影响主流程。 */
function aiGatewayCfg() {
  return {
    url: process.env.AI_GATEWAY_URL || 'http://127.0.0.1:7863/v1/chat/completions',
    key: process.env.AI_GATEWAY_KEY || '',   // 硬编码已移除（公开发布）：请设置 AI_GATEWAY_KEY 环境变量
    model: process.env.AI_VISION_MODEL || 'cn:deepseek-v4.1-flash'
  };
}

function capToBuffer(img) {
  if (Buffer.isBuffer(img)) return img;
  const s = String(img || '');
  if (s.startsWith('data:')) return Buffer.from(s.split(',')[1] || '', 'base64');
  // 站点返回的是裸 JPEG 二进制串
  return Buffer.from(s, 'latin1');
}

async function aiAnswerCaptcha(img) {
  try {
    const cfg = aiGatewayCfg();
    if (!cfg.url || !cfg.key) return null;
    const b64 = capToBuffer(img).toString('base64');
    if (!b64 || b64.length < 100) return null;
    const body = JSON.stringify({
      model: cfg.model,
      messages: [{
        role: 'user',
        content: [
          { type: 'text', text: '这是验证码图片，形如 a+b= 的算式。只回答计算结果的数字，不要任何其他字符。' },
          { type: 'image_url', image_url: { url: 'data:image/jpeg;base64,' + b64 } }
        ]
      }],
      max_tokens: 16,
      temperature: 0
    });
    const ctrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
    const timer = ctrl ? setTimeout(() => ctrl.abort(), 25000) : null;
    const r = await fetch(cfg.url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Authorization': 'Bearer ' + cfg.key },
      body,
      signal: ctrl ? ctrl.signal : undefined
    });
    if (timer) clearTimeout(timer);
    if (!r.ok) return null;
    const j = await r.json();
    const txt = ((j.choices && j.choices[0] && j.choices[0].message &&
                  j.choices[0].message.content) || '').trim();
    const m = txt.match(/-?\d{1,4}/);
    if (!m) return null;
    const n = Number(m[0]);
    return Number.isFinite(n) ? n : null;
  } catch (e) {
    return null;
  }
}

/* 自动登录：先用本地 OCR（libeq），识别不出/登录失败 → AI 视觉兜底 */
async function autoLogin() {
  const LIBEQ = require('./libeq.js');
  for (let i = 0; i < 4; i++) {
    try {
      const cap = await fetchLoginCaptcha();
      let ans = null;
      try {
        const rec = LIBEQ.recognizeEquation(cap.img);
        if (rec && rec.answer) ans = rec.answer;
      } catch (e) { /* OCR 异常走 AI */ }
      if (ans == null) {
        ans = await aiAnswerCaptcha(cap.img);
        if (ans != null) log('info', '本地 OCR 失败，AI 识别验证码 = ' + ans);
      }
      if (ans == null) continue;
      const r = await loginSite(cap.key, ans);
      if (r.ok) return true;
    } catch (e) { /* 重试 */ }
  }
  return false;
}

/* 站点登录态保活：>24h 有效则跳过；临期尝试 OCR 自动登录 */
async function ensureSiteToken() {
  const exp = siteTokenExp();
  if (exp > Date.now() / 1000 + 86400) return 'ok';
  try {
    if (await autoLogin()) return 'renewed';
    log('err', '登录态临期且自动登录未成功——打开一次网页版或等待 AI 兜底续期');
    return 'failed';
  } catch (e) {
    log('err', '自动登录异常: ' + e.message);
    return 'failed';
  }
}

/* ---------------- 服务端过观看验证 ----------------
 * 站点按浏览量风控：详情/磁力接口会回 need_view_verify。
 * 用本地 OCR 模板（97% 准确率）自动过码，最多试 4 次。 */
async function passGate() {
  const gate = require('./libgate');
  let lastErr = '';
  for (let i = 0; i < 4; i++) {
    try {
      const j = await siteApi('/prod/api/v1/getViewGateCaptcha');
      const cd = j && j.data;
      if (!cd || !cd.key || !cd.img) throw new Error('验证码获取失败');
      const b64 = String(cd.img).split(',', 2)[1] || '';
      const r = gate.recognize(Buffer.from(b64, 'base64'));
      if (!r || !r.code || r.code.indexOf('?') >= 0) throw new Error('识别不出字符');
      const v = await siteApiPost('/prod/api/v1/verifyMovieView', { code: r.code, key: cd.key });
      if (!v || v.code !== 200) throw new Error((v && v.message) || '验证未通过');
      if (v.data && v.data.access_token) { cfg.siteToken = v.data.access_token; save(); }
      log('info', '已通过观看验证（第 ' + (i + 1) + ' 次识别）');
      return true;
    } catch (e) {
      lastErr = e.message;
    }
  }
  throw new Error('观看验证未通过：' + lastErr);
}

/* 详情/磁力请求：遇到 need_view_verify 就先过码再重试一次 */
async function siteApiGated(pathname) {
  let j = await siteApi(pathname);
  if (j && j.code === 200 && j.data && j.data.need_view_verify) {
    await passGate();
    j = await siteApi(pathname);
  }
  return j;
}

/* ===== 本地磁力库 =====
 * 优先从统一资源总库(libunified 共享单例的 .m 视图)；无总库则回退 mag-extra.json。
 * 本地优先：命中直接返回，速度快、离线可用；没命中再走不太灵实时查询兜底。 */
const LOCAL_MAG_FILE = '/workspace/resource-app-v2/server-data/mag-extra.json';
const LIBUNIFIED = require('./libunified.js');
let localMagDb = null;
function loadLocalMag() {
  if (localMagDb !== null) return localMagDb;
  try {
    let raw = null;
    let fromUnified = false;
    // 统一总库优先（共享单例，不重复读92MB文件）
    try {
      const uv = LIBUNIFIED.views();
      if (uv && uv.m && Object.keys(uv.m).length) { raw = uv.m; fromUnified = true; }
    } catch (e) { raw = null; }
    // 回退旧分库
    if (!raw) raw = JSON.parse(fs.readFileSync(LOCAL_MAG_FILE, 'utf8'));
    // 复制成独立对象，避免给共享视图对象加 __norm 造成污染
    const mag = {};
    for (const k of Object.keys(raw)) mag[k] = raw[k];
    mag.__norm = {};
    for (const k of Object.keys(mag)) {
      if (k === '__norm') continue;
      const n = normTitle(k);
      if (n && !mag.__norm[n]) mag.__norm[n] = k;
    }
    localMagDb = mag;
    log('info', '本地磁力库已加载(' + (fromUnified ? '统一总库' : '分库') + ')：' + (Object.keys(mag).length - 1) + ' 片名');
  } catch (e) {
    localMagDb = { __norm: {} };
  }
  return localMagDb;
}
function normTitle(s) {
  return String(s || '').replace(/[\s._\-—·,，:：;；!！?？'"“”()（）\[\]【】]+/g, '').toLowerCase();
}
/* 本地磁力搜索，返回与 searchMagnetsGrouped 相同的 groups 格式。
 * 精确/包含匹配片名，取最相关的若干部，每部磁力按 hash 去重。 */
function searchMagnetsLocal(keyword, limit) {
  limit = limit || 1000;
  const db = loadLocalMag();
  const nk = normTitle(keyword);
  if (!nk || nk.length < 2) return [];
  const hits = [];
  for (const n of Object.keys(db.__norm || {})) {
    const key = db.__norm[n];
    const arr = db[key] || [];
    let score = 0;
    if (n === nk) score = 100;                                    // 精确匹配
    else if (n.includes(nk)) score = 80 - Math.min(n.length - nk.length, 30);
    else if (nk.includes(n) && n.length >= 3) score = 60 - Math.min(nk.length - n.length, 30);
    if (!score) continue;
    // 单集碎片降权（片名带 SxxExx / EPxx / .mkv.mp4 结尾的），避免挤占主资源展示位
    if (/S\d{1,2}E\d{2,3}|EP\d{2,4}|\.(mkv|mp4|avi|ts)$/i.test(key)) score -= 40;
    // 资源数加权：条数多的（主资源组）优先
    score += Math.min(arr.length, 20) / 2;
    hits.push({ key: key, score: score });
  }
  if (!hits.length) return [];
  hits.sort((a, b) => b.score - a.score);
  const groups = [];
  const seenHash = {};
  for (const h of hits.slice(0, 20)) {
    const arr = db[h.key] || [];
    const mags = [];
    for (const x of arr) {
      const u = String(x.url || '').trim();
      if (!/^(magnet:|ed2k:\/\/)/i.test(u)) continue;
      const hm = /btih:([0-9a-f]{32,40})/i.exec(u) || /\|([0-9a-f]{32})\|/i.exec(u);
      const dk = hm ? hm[1].toLowerCase() : u;
      if (seenHash[dk]) continue;
      seenHash[dk] = 1;
      // 从 ed2k 的文件名提取展示名
      let nm = h.key;
      const em = /ed2k:\/\/\|file\|([^|]+)/i.exec(u);
      if (em) nm = decodeURIComponent(em[1]).replace(/\.[a-z0-9]+$/i, '').slice(0, 60);
      mags.push({ name: nm, magnet: u, size: '', definition: /ed2k:\/\//i.test(u) ? 'ed2k' : '', date: '' });
      if (mags.length >= limit) break;
    }
    if (mags.length) groups.push({ title: h.key, year: '', id: 'local', magnets: mags, local: true });
  }
  return groups;
}

/* 求片补充源：搜索"不太灵"站点 → 取详情种子 → 拿磁力链接（不提交离线）。
 * 供群友@求片时，影库没收录也能提供磁力。返回 [{name, magnet, size, definition}]。 */
async function searchMagnets(keyword, limit) {
  limit = limit || 8;
  const out = [];
  // 本地库优先
  const lg = searchMagnetsLocal(keyword, limit);
  if (lg.length) {
    for (const g of lg) for (const m of g.magnets) {
      out.push({ name: m.name, magnet: m.magnet, size: m.size, definition: m.definition, date: m.date });
      if (out.length >= limit) return out;
    }
    if (out.length) return out;
  }
  try {
    const j = await siteApiGated('/prod/api/v1/getVideoList?sb=' + encodeURIComponent(String(keyword).trim()) + '&sk=all&page=1&limit=10');
    const rows = (j && j.data && (j.data.data || j.data.list)) || [];
    if (process.env.MAGDBG) console.error('[dbg] rows', rows.length, 'code', j && j.code);
    if (!rows.length) return out;
    // 取标题最匹配的片
    const needle = String(keyword).trim().toLowerCase();
    let pick = rows[0];
    for (const r of rows) {
      const t = String(r.name || r.title || '').toLowerCase();
      if (t === needle) { pick = r; break; }
    }
    const id = pick.idcode || pick.id || pick.code;   /* 站点详情接口只认 idcode（实测 2026-12-19） */
    if (!id) return out;
    const dj = await siteApiGated('/prod/api/v1/getVideoDetail?id=' + encodeURIComponent(id));
    const seeds = (dj && dj.data && dj.data.all_seeds) || [];
    if (process.env.MAGDBG) console.error('[dbg] id', id, 'seeds', seeds.length, 'msg', dj && dj.message);
    if (!seeds.length) return out;
    // 按网站更新时间(ezt)降序、剔 ISO，取前 N 个
    // 用户规则：磁力按更新时间排序（对应集数更新顺序），不按体积
    const cand = seeds.filter(function (s) { return !/\.iso\b/i.test(s.zname || ''); })
                      .sort(function (a, b) { return String(b.ezt || '').localeCompare(String(a.ezt || '')); })
                      .slice(0, limit);
    // 并发取磁力链接（每条约0.3s，串行223条要77s，6路并发压到~15s）
    const pool = 6;
    for (let i = 0; i < cand.length; i += pool) {
      const batch = cand.slice(i, i + pool);
      const results = await Promise.all(batch.map(async function (s) {
        try {
          /* 站点详情里的 all_seeds 已带 zlink（磁力直链，实测 2026-12-19），
           * 优先用它，省一次接口调用；取不到再走 recordMagnetView。 */
          let link = (s.zlink && /^magnet:/i.test(String(s.zlink))) ? String(s.zlink) : '';
          if (!link) {
            const mj = await siteApiGated('/prod/api/v1/recordMagnetView?id=' + encodeURIComponent(s.id) + '&grant=');
            link = mj && mj.data && (mj.data.zlink || mj.data.link);
          }
          if (link && /^magnet:/i.test(link)) {
            return { name: String(s.zname || pick.name || keyword).slice(0, 60), magnet: link, size: String(s.zsize || ''), definition: String(s.definition_group || ''), date: String(s.ezt || '') };
          }
        } catch (e) { /* 单个磁力失败不影响其他 */ }
        return null;
      }));
      if (process.env.MAGDBG) console.error('[dbg] batch', i, 'got', results.filter(Boolean).length);
      results.forEach(function (r) { if (r) out.push(r); });
    }
  } catch (e) { if (process.env.MAGDBG) console.error('[dbg] 搜索异常:', e.message); }
  return out;
}

/* 求片补充（模糊搜索·分组版）：片名在「不太灵」可能匹配多部剧（如"进击的巨人"9部）。
 * 遍历全部匹配剧，每部取磁力并按剧分组返回，便于群内区分展示。
 * 返回 [{ title, year, id, magnets:[{name,magnet,size,definition,date}] }]。
 * 每部剧的磁力按更新时间(ezt)降序；电影-only 结果合并为一组。 */
/* 作品键：
 * - 剧集（有季号"第X季"/SxxExx）→ T|剧名|季号（第1季的单集和整季聚合到一起）
 * - 电影/系列片（无季号，含副标题或序号）→ M|完整片名|年份（生化危机3灭绝/终章/5惩罚 各自独立） */
function workKeyOf(title, name) {
  const s = String(title || name || '');
  const cn = { '一':1,'二':2,'三':3,'四':4,'五':5,'六':6,'七':7,'八':8,'九':9,'十':10 };
  let season = 0;
  const em = /[Ss](\d{1,2})[Ee]\d{2,3}/.exec(s);
  if (em) season = parseInt(em[1], 10);
  const cm = /第([一二三四五六七八九十\d]+)季/.exec(s);
  if (cm && !season) season = /^\d+$/.test(cm[1]) ? parseInt(cm[1], 10) : (cn[cm[1]] || 0);
  const year = (s.match(/\b(19\d{2}|20\d{2})\b/) || [])[0] || '';
  if (season) {
    // 剧集：取开头连续中文作剧名
    const zh = (s.match(/[\u4e00-\u9fa5]{2,}/g) || [])[0] || s.split(/[.\[\]]/)[0];
    const base = zh.replace(/第[一二三四五六七八九十\d]+季/g, '').trim();
    return 'T|' + (base || '未知').toLowerCase() + '|S' + season;
  }
  // 电影/系列：取核心中文片名（去英文/年份/技术后缀），同名片聚一起
  let coreName = s.replace(/\([^)]*\)/g, '').replace(/[（(][^）)]*[）)]/g, '')
    .replace(/[A-Za-z0-9]{4,}/g, '')   // 去英文名/长数字串
    .replace(/[.\s_\-—·:：,，\[\]【】]/g, '')
    .replace(/蓝光原盘|中文字幕|国语|粤语|全集|WEB|UHD|V\d|Remux|HDR|2160p|1080p/gi, '');
  return 'M|' + (coreName || '未知');
}

async function searchMagnetsGrouped(keyword, limit) {
  limit = limit || 1000;
  // 本地库 + 在线库全部推送：的所有磁力打平，按作品键聚合，hash去重
  const rawItems = [];   // {title, name, magnet, size, definition, date, year, src}
  function addMagnet(title, m) {
    const link = String(m.magnet || m.url || '').trim();
    if (!/^magnet:/i.test(link)) return;
    rawItems.push({
      title: title, name: String(m.name || title).slice(0, 60), magnet: link,
      size: String(m.size || ''), definition: String(m.definition || ''), date: String(m.date || ''),
      year: String(m.year || ''), src: m.src || 'local'
    });
  }
  // 1) 本地库全部磁力
  const localGroups = searchMagnetsLocal(keyword, 100000);
  localGroups.forEach(function (g) { (g.magnets || []).forEach(function (m) { addMagnet(g.title, m); }); });
  // 2) 在线库（不太灵）全部磁力
  try {
    const j = await siteApiGated('/prod/api/v1/getVideoList?sb=' + encodeURIComponent(String(keyword).trim()) + '&sk=all&page=1&limit=30');
    const rows = (j && j.data && (j.data.data || j.data.list)) || [];
    for (const r of rows) {
      const id = r.idcode || r.id || r.code;   /* 站点详情接口只认 idcode（实测 2026-12-19） */
      if (!id) continue;
      try {
        const dj = await siteApiGated('/prod/api/v1/getVideoDetail?id=' + encodeURIComponent(id));
        const seeds = (dj && dj.data && dj.data.all_seeds) || [];
        const cand = seeds.filter(function (s) { return !/\.iso\b/i.test(s.zname || ''); })
                          .sort(function (a, b) { return String(b.ezt || '').localeCompare(String(a.ezt || '')); })
                          .slice(0, limit);
        const pool = 6;
        for (let i = 0; i < cand.length; i += pool) {
          const batch = cand.slice(i, i + pool);
          const results = await Promise.all(batch.map(async function (s) {
            try {
              let link = (s.zlink && /^magnet:/i.test(String(s.zlink))) ? String(s.zlink) : '';
              if (!link) {
                const mj = await siteApiGated('/prod/api/v1/recordMagnetView?id=' + encodeURIComponent(s.id) + '&grant=');
                link = mj && mj.data && (mj.data.zlink || mj.data.link);
              }
              if (link && /^magnet:/i.test(link)) {
                return { name: String(s.zname || r.title || keyword).slice(0, 60), magnet: link, size: String(s.zsize || ''), definition: String(s.definition_group || ''), date: String(s.ezt || ''), year: String(r.years || '') };
              }
            } catch (e) {}
            return null;
          }));
          results.forEach(function (x) { if (x) addMagnet(String(r.title || keyword), x); });
        }
      } catch (e) { /* 单部失败不影响其他 */ }
    }
  } catch (e) { /* 在线失败静默，仍有本地结果 */ }

  // 3) 按作品键聚合 + hash去重
  const byWork = {};
  const seenHash = {};
  let dupHash = 0;
  for (const it of rawItems) {
    const hm = /btih:([0-9a-f]{40})/i.exec(it.magnet);
    if (hm) {
      const h = hm[1].toLowerCase();
      if (seenHash[h]) { dupHash++; continue; }
      seenHash[h] = 1;
    }
    const key = workKeyOf(it.title, it.name);
    if (!byWork[key]) {
      // 展示标题：T|剧名|S季 → "剧名 第X季"；M|片名|年份 → 片名
      const parts = key.split('|');
      let disp;
      if (parts[0] === 'T') {
        disp = parts[1] + ' 第' + parts[2].replace('S', '') + '季';
      } else {
        disp = it.title || parts[1];   // 电影用原始标题（保留副标题）
      }
      byWork[key] = { title: disp, year: it.year, id: '', magnets: [] };
    }
    byWork[key].magnets.push({ name: it.name, magnet: it.magnet, size: it.size, definition: it.definition, date: it.date });
    if (!byWork[key].year && it.year) byWork[key].year = it.year;
  }
  const groups = Object.keys(byWork).map(function (k) { return byWork[k]; });
  // 每组磁力按更新时间降序（ezt），无时间的排后
  groups.forEach(function (g) {
    g.magnets.sort(function (a, b) { return String(b.date || '').localeCompare(String(a.date || '')); });
  });
  // 组按磁力数降序
  groups.sort(function (a, b) { return b.magnets.length - a.magnets.length; });
  log('info', '磁力《' + keyword + '》：本地' + localGroups.length + '组+在线 → 聚合' + groups.length + '作品/' + rawItems.length + '磁力（去重' + dupHash + '）');
  return groups;
}

/* 求片补充：按片名取「不太灵」站点的网盘链接（115/夸克/光鸭/迅雷/百度等）
 * 与 searchMagnets 共用鉴权，从 getVideoDetail 的 movies_online_seed 提取，全部返回不截断。
 * 返回 [{name, type, label, url, pin, date}]。失败返回空数组，不影响主流程。 */
async function searchNetdisks(keyword) {
  const out = [];
  const LABEL = {
    baidu: '百度网盘', ali: '阿里网盘', aliyundrive: '阿里网盘', quark: '夸克网盘',
    xunlei: '迅雷网盘', guangya: '光鸭云盘', '115': '115网盘', pan123: '123网盘',
    uc: 'UC网盘', tianyi: '天翼云盘', mobile: '移动网盘'
  };
  try {
    const j = await siteApiGated('/prod/api/v1/getVideoList?sb=' + encodeURIComponent(String(keyword).trim()) + '&sk=all&page=1&limit=10');
    const rows = (j && j.data && (j.data.data || j.data.list)) || [];
    if (!rows.length) return out;
    const needle = String(keyword).trim().toLowerCase();
    let pick = rows[0];
    for (const r of rows) {
      const t = String(r.name || r.title || '').toLowerCase();
      if (t === needle) { pick = r; break; }
    }
    const id = pick.idcode || pick.id || pick.code;   /* 站点详情接口只认 idcode（实测 2026-12-19） */
    if (!id) return out;
    const dj = await siteApiGated('/prod/api/v1/getVideoDetail?id=' + encodeURIComponent(id));
    const src = (dj && dj.data && dj.data.movies_online_seed) || {};
    for (const k of Object.keys(src)) {
      for (const s of (src[k] || [])) {
        const url = String(s.link || '').trim();
        if (!url) continue;
        out.push({
          name: String(s.seed_name || s.name || pick.name || keyword).slice(0, 60),
          type: String(s.type || k),
          label: LABEL[s.type || k] || String(s.type || k),
          url: url,
          pin: String(s.code || '').trim(),
          date: String(s.created_at || s.updated_at || '')
        });
      }
    }
  } catch (e) { /* 网盘补充失败静默 */ }
  return out;
}

/* ---------------- 115 具体操作 ---------------- */

function taskLists() {
  return api115('/web/lixian/', { ct: 'lixian', ac: 'task_lists' });
}

/* 校验 Cookie 是否有效 */
async function checkCookie() {
  const j = await taskLists();
  if (!j || j.state !== true) throw new Error((j && j.error) || 'Cookie 无效或已过期');
  return true;
}

/* 查询 115 云下载真实剩余配额：https://clouddownload.115.com/?ac=get_quota_info
 * 返回 { quota: 剩余, total: 总量 }；失败返回 null（退回本地月度计数兜底）。 */
async function fetchOfflineQuota() {
  if (!cfg.cookie) return null;
  try {
    const r = await raw('https://clouddownload.115.com/?ac=get_quota_info', {
      headers: { Referer: 'https://115.com/', Cookie: cfg.cookie, 'User-Agent': UA_PC }
    });
    let j = null;
    try { j = parseJson(r.text); } catch (e) { j = null; }
    if (!j || j.state !== true) return null;
    return { quota: Math.max(0, Number(j.quota) || 0), total: Number(j.total) || 0 };
  } catch (e) { return null; }
}

/* 离线保存目录列表（pid=0 是根目录）
 * 老的 lixian ac=dir 已下线，改走 webapi.115.com/files；
 * 注意 webapi 的目录参数也是 cid（pid 会被忽略、永远返回根目录）；
 * 文件夹项的特征：fc===0 且带 cid（自身 id），文件项是 fid。 */
async function dirList(pid) {
  const q = new URLSearchParams({ aid: '1', cid: String(pid || 0), offset: '0', limit: '1000', show_dir: '1', format: 'json', _: String(Date.now()) });
  const url = 'https://webapi.115.com/files?' + q.toString();
  const res = await raw(url, { headers: { 'Cookie': cfg.cookie, 'User-Agent': UA_PC, 'Referer': 'https://115.com/' } });
  if (res.status !== 200) throw new Error('115 目录接口 HTTP ' + res.status);
  let j;
  try { j = parseJson(res.text); } catch (e) { throw new Error('115 目录返回异常（Cookie 可能已失效）'); }
  if (!j || j.state !== true) throw new Error((j && j.error) || '获取目录失败');
  const rows = j.data || [];
  return rows.filter(function (x) { return x && x.fc === 0 && x.cid && x.n; })
    .map(function (x) { return { id: String(x.cid), name: String(x.n), pid: String(x.pid != null ? x.pid : (pid || 0)) }; });
}

/* 列出目录里的「文件」（fc=1）：返回 {fid, name}。用于转存后定位新文件并改名。 */
async function listTargetFiles(pid) {
  const q = new URLSearchParams({ aid: '1', cid: String(pid || 0), offset: '0', limit: '1000', show_dir: '0', format: 'json', _: String(Date.now()) });
  const res = await raw('https://webapi.115.com/files?' + q.toString(), { headers: { 'Cookie': cfg.cookie, 'User-Agent': UA_PC, 'Referer': 'https://115.com/' } });
  if (res.status !== 200) return [];
  let j;
  try { j = parseJson(res.text); } catch (e) { return []; }
  if (!j || j.state !== true) return [];
  return (j.data || []).filter(function (x) { return x && x.fc === 1 && x.fid && x.n; })
    .map(function (x) { return { fid: String(x.fid), n: String(x.n), name: String(x.n) }; });
}

/* 删除 115 网盘里的文件（webapi.115.com/files/delete）。
 * 用于磁力离线后清理非视频文件——115 离线种子会把种子里所有文件都下载，
 * 提交时无法只选视频，只能落地后删掉 .ass/.srt/.docx/.txt 等非视频。 */
async function deleteFiles(fids) {
  if (!cfg.cookie || !fids || !fids.length) return { ok: 0, failed: 0 };
  const pairs = fids.map(function (fid) { return 'file_id[]=' + encodeURIComponent(String(fid)); });
  let ok = 0, failed = 0;
  const BATCH = 20;   // 小批量，避免 115 删除接口风控
  for (let i = 0; i < pairs.length; i += BATCH) {
    const batch = pairs.slice(i, i + BATCH);
    const cnt = Math.min(BATCH, pairs.length - i);
    let done = false;
    // 115 偶发「服务器开小差了，稍后再试吧」= 软限流，退避重试
    for (let attempt = 0; attempt < 4 && !done; attempt++) {
      try {
        const res = await raw('https://webapi.115.com/files/delete', {
          method: 'POST',
          headers: { 'Content-Type': 'application/x-www-form-urlencoded', 'Cookie': cfg.cookie, 'User-Agent': UA_PC, 'Referer': 'https://115.com/' },
          body: batch.join('&')
        });
        let j = null; try { j = JSON.parse(res.text); } catch (e) {}
        if (res.status === 200 && j && j.state === true) { ok += cnt; done = true; }
        else {
          const err = String((j && (j.error || j.error_msg)) || '');
          if (/小差|稍后|频繁|限流|retry/i.test(err) && attempt < 3) {
            await sleep(3000 * (attempt + 1));   // 3s/6s/9s 退避
          } else {
            failed += cnt; done = true;
            log('warn', '删除失败（' + err.slice(0, 30) + '）' + cnt + ' 个', '');
          }
        }
      } catch (e) {
        if (attempt < 3) await sleep(2000 * (attempt + 1));
        else { failed += cnt; done = true; }
      }
    }
    await sleep(1500);   // 批间隔，降低风控概率
  }
  return { ok: ok, failed: failed };
}

/* 添加离线任务：
 * 实测目标目录参数是 wp_path_id（pid/cid 均被忽略、任务会落到默认「云下载」），
 * 且必须先从 ct=offline&ac=space 取 sign，配 time（毫秒）一起提交 */
async function addTask(magnet, pid) {
  const target = String(pid || '0');
  const ts = Date.now();
  const rs = await raw(B115 + '/?ct=offline&ac=space&_=' + ts, { headers: { Referer: B115 + '/', Cookie: cfg.cookie, 'User-Agent': UA_PC } });
  let sign = '';
  try { sign = parseJson(rs.text).sign || ''; } catch (e) { /* sign 拿不到也让提交自己报错 */ }
  return api115('/web/lixian/', { ct: 'lixian', ac: 'add_task_url' }, {
    url: magnet,
    savepath: '',
    wp_path_id: target,
    sign: sign,
    time: String(ts)
  }).then(function (j) {
    if (!j || j.state !== true) throw new Error((j && (j.error || j.error_msg || (j.errtype ? j.errtype + ' ' + j.errcode : ''))) || '添加离线任务失败');
    return j;
  });
}

/* 删除 115 离线任务（仅删除任务记录，不删已下载文件；用于失败任务重试前清理）。
 * 参考 web 端：space 接口拿 sign/time，再 ac=task_del + hash[0]；失败静默返回 false。 */
async function deleteTaskByHash(hash) {
  if (!hash) return false;
  const ts = Date.now();
  const headers = { Referer: B115 + '/', Cookie: cfg.cookie, 'User-Agent': UA_PC };
  const rs = await raw(B115 + '/?ct=offline&ac=space&_=' + ts, { headers: headers });
  let sp = {};
  try { sp = parseJson(rs.text) || {}; } catch (e) { sp = {}; }
  const form = {
    sign: sp.sign || '',
    time: String(sp.time != null ? sp.time : ts),
    'hash[0]': String(hash)
  };
  if (sp.user_id != null) form.uid = String(sp.user_id);
  else if (cfg.user && cfg.user.id != null) form.uid = String(cfg.user.id);
  const j = await api115('/web/lixian/', { ct: 'lixian', ac: 'task_del' }, form);
  return !!(j && j.state);
}

/* ---------------- 离线任务盘点与失败清理 ----------------
 * 115 的“下载失败”任务会一直堆在离线列表里（失败同样扣额度），且不属于本服务的换源逻辑，
 * 长期累积（2026-12-21 排查时 1267 个）。这里提供只读盘点 + 批量清理能力：
 *   - 默认 dryRun，只统计不删除；
 *   - 只删 status=-1（失败）的任务，绝不碰 status=1（进行中）与已完成；
 *   - 分批提交（每批 20 个 hash），批间停顿，避免触发风控。 */
async function listOfflineTasks(page) {
  const ts = Date.now();
  const url = B115 + '/web/lixian/?ct=lixian&ac=task_lists&page=' + page + '&limit=30&_=' + ts;
  const rs = await raw(url, { headers: { Referer: B115 + '/web/lixian/', Cookie: cfg.cookie, 'User-Agent': UA_PC } });
  let j = {};
  try { j = parseJson(rs.text) || {}; } catch (e) { j = {}; }
  return { tasks: (j && j.tasks) || [], count: Number(j && j.count) || 0, pageCount: Number(j && j.page_count) || 1 };
}

async function deleteTasksByHash(hashes) {
  const list = (hashes || []).filter(Boolean);
  if (!list.length) return false;
  const ts = Date.now();
  const headers = { Referer: B115 + '/', Cookie: cfg.cookie, 'User-Agent': UA_PC };
  const rs = await raw(B115 + '/?ct=offline&ac=space&_=' + ts, { headers: headers });
  let sp = {};
  try { sp = parseJson(rs.text) || {}; } catch (e) { sp = {}; }
  const form = { sign: sp.sign || '', time: String(sp.time != null ? sp.time : ts) };
  if (sp.user_id != null) form.uid = String(sp.user_id);
  else if (cfg.user && cfg.user.id != null) form.uid = String(cfg.user.id);
  list.forEach(function (h, i) { form['hash[' + i + ']'] = String(h); });
  const j = await api115('/web/lixian/', { ct: 'lixian', ac: 'task_del' }, form);
  return !!(j && j.state);
}

/* 扫描离线列表统计失败任务；dryRun=false 时删除。
 * opts: { dryRun=true, maxPages=40, max=200, batch=20 } */
async function cleanupFailedTasks(opts) {
  const o = opts || {};
  const dry = o.dryRun !== false;
  const maxPages = Math.max(1, Math.min(600, Number(o.maxPages) || 40));
  const max = Math.max(1, Math.min(2000, Number(o.max) || 200));
  const batch = Math.max(1, Math.min(50, Number(o.batch) || 20));
  const failed = [];
  const seen = new Set();
  let scanning = 0, running = 0, caused = 0, pageCount = 1;
  for (let page = 1; page <= maxPages && page <= pageCount; page++) {
    let r;
    try { r = await listOfflineTasks(page); } catch (e) { break; }
    scanning++;
    pageCount = Math.max(1, r.pageCount);
    r.tasks.forEach(function (t) {
      const st = Number(t && t.status);
      if (st === 1) running++;
      if (st === -1) {
        caused++;
        const h = String(t.info_hash || '');
        if (h && !seen.has(h)) { seen.add(h); failed.push({ hash: h, name: String(t.name || '').slice(0, 80) }); }
      }
    });
    if (failed.length >= max) break;
    await new Promise(function (r2) { setTimeout(r2, 120); });
  }
  const out = { dryRun: dry, pages: scanning, pageCount: pageCount, totalFailed: caused, running: running, collected: failed.length, deleted: 0, failedDel: 0 };
  if (dry) { out.sample = failed.slice(0, 8); return out; }
  for (let i = 0; i < failed.length; i += batch) {
    const part = failed.slice(i, i + batch).map(function (x) { return x.hash; });
    let ok = false;
    try { ok = await deleteTasksByHash(part); } catch (e) { ok = false; }
    if (ok) out.deleted += part.length; else out.failedDel += part.length;
    await new Promise(function (r) { setTimeout(r, 400); });
  }
  log('warn', '失败离线任务清理：扫描 ' + scanning + ' 页，删除 ' + out.deleted + ' 个（失败 ' + out.failedDel + '）', '');
  notify('offline_cleanup', { title: '失败任务清理', reason: '删除 ' + out.deleted + ' 个失败离线任务（失败 ' + out.failedDel + '）', deleted: out.deleted, failed: out.failedDel });
  return out;
}

/* ---------------- 「云下载」孤儿文件夹搬到「待归档」 ----------------
 * 背景（2026-12-21 排查）：21:16 之前的配置把离线保存目录写成了一个无效 ID，
 * 115 收到无效 wp_path_id 就把任务落到了默认的「云下载」目录，而不是「待归档」。
 * 这些已经下完的产物仍留在「云下载」里，需要搬到「待归档」（用户指定的最终落地目录）。
 * 做法：列「云下载」的子目录 → 排除仍然匹配「进行中任务」的名字（还在下载，先不动）→
 *       其余逐个移到「待归档」（cfg.pid）。已移动的不会再出现在云下载，天然幂等。 */
async function moveCloudToArchive(opts) {
  const o = opts || {};
  if (!cfg.cookie) throw new Error('还没有配置 115 Cookie');
  const cloudId = await findCloudDownloadDirId();
  if (!cloudId) return { ok: false, reason: '找不到云下载目录' };
  let running = [];
  try { const j = await listOfflineTasks(1); running = (j.tasks || []).filter(function (t) { return Number(t.status) === 1; }).map(function (t) { return String(t.name || ''); }); } catch (e) {}
  const dirs = await dirList(cloudId);
  const movable = dirs.filter(function (x) {
    const n = String(x.name || '');
    if (!n) return false;
    return !running.some(function (rn) { return rn && (n.indexOf(rn.slice(0, 20)) >= 0 || rn.indexOf(n.slice(0, 20)) >= 0); });
  });
  if (!movable.length) return { ok: true, total: dirs.length, movable: 0, moved: 0, skipped: dirs.length };
  if (o.dryRun === true) return { ok: true, dryRun: true, total: dirs.length, movable: movable.length, sample: movable.slice(0, 5).map(function (x) { return String(x.name).slice(0, 60); }) };
  let moved = 0, failed = 0;
  const sleep = function (ms) { return new Promise(function (r) { setTimeout(r, ms); }); };
  for (const d of movable) {
    let ok = false;
    /* 115 files/move 有频控：连续调用会静默失败（state 仍 true 但没动）。失败/未生效就退避重试。
     * 注意 115 的 files/move 里 pid = **目标**目录 id，不是源目录（源由 fid 本身决定）。 */
    for (let attempt = 0; attempt < 3 && !ok; attempt++) {
      try {
        const res = await raw('https://webapi.115.com/files/move', {
          method: 'POST',
          headers: { Referer: 'https://115.com/', Cookie: cfg.cookie, 'User-Agent': UA_PC, 'Content-Type': 'application/x-www-form-urlencoded' },
          body: new URLSearchParams({ pid: String(cfg.pid), fid: String(d.id) }).toString()
        });
        let j = {}; try { j = JSON.parse(res.text); } catch (e) {}
        if (j && j.state) ok = true;
      } catch (e) {}
      if (!ok) await sleep(1200);
      else await sleep(700);
    }
    if (ok) moved++; else failed++;
  }
  log('info', '云下载→待归档：共 ' + dirs.length + ' 个，可移 ' + movable.length + '，已移 ' + moved + '（失败 ' + failed + '）', '');
  return { ok: true, total: dirs.length, movable: movable.length, moved: moved, failed: failed };
}

/* 找「云下载」目录的 cid（按名字在根目录里找） */
async function findCloudDownloadDirId() {
  try {
    const root = await dirList(0);
    const hit = root.find(function (x) { return String(x.name || '').trim() === '云下载'; });
    return hit ? hit.id : null;
  } catch (e) { return null; }
}

/* ---------------- 115 分享链接转存 ----------------
 * 群/QQ 机器人场景：识别 115 分享链接（115.com / 115cdn.com / anxia.com 等域名）
 * → share/snap 递归列出全部文件 → share/receive 批量转存到指定目录（待归档）
 * 实测：转存参数是 file_id（逗号分隔），老的 fid[] 形式与 /share/receive/ 尾斜杠路径均已下线 */

const SHARE_RE = /https?:\/\/(?:[a-z0-9-]+\.)*(?:115\.com|115cdn\.com|anxia\.com)\/s\/([A-Za-z0-9]{6,})(?:[^\s#]*)?(?:[?&]password=([A-Za-z0-9]+)|#([A-Za-z0-9]+))?/gi;

function parseShareLinks(text) {
  const out = [], seen = {};
  const pwdInText = /(?:password|密码|提取码|访问码|码)[:=：\s]*([A-Za-z0-9]{4,8})/i.exec(String(text || ''));
  let m;
  SHARE_RE.lastIndex = 0;
  while ((m = SHARE_RE.exec(String(text || '')))) {
    const code = m[1];
    /* 优先取 URL 自带 ?password=（多链接消息里每条密码不同，不能用全文第一个） */
    const urlPw = (/[?&]password=([A-Za-z0-9]+)/i.exec(m[0]) || [])[1] || '';
    if (seen[code]) continue;
    seen[code] = 1;
    out.push({ share_code: code, receive_code: urlPw || m[2] || m[3] || (pwdInText ? pwdInText[1] : '') });
  }
  return out;
}

function shareHeaders() {
  return { Cookie: cfg.cookie, 'User-Agent': UA_PC, Referer: 'https://115.com/' };
}

/* 列分享某层内容：文件夹项 fc===0（自身 ID 在 cid），文件项 fc===1（ID 在 fid） */
async function shareSnap(sc, rc, cid) {
  const q = new URLSearchParams({ share_code: sc, receive_code: rc || '', cid: String(cid || 0), offset: '0', limit: '1152', format: 'json', _: String(Date.now()) });
  const res = await raw('https://webapi.115.com/share/snap?' + q.toString(), { headers: shareHeaders() });
  if (res.status !== 200) throw new Error('分享接口 HTTP ' + res.status);
  let j;
  try { j = parseJson(res.text); } catch (e) { throw new Error('分享返回异常'); }
  if (!j || j.state !== true) throw new Error((j && j.error) || '分享获取失败');
  const data = j.data || {};
  const list = data.list || [];
  return {
    title: (data.shareinfo && data.shareinfo.share_title) || '',
    count: Number(data.count) || 0,
    fileSize: Number((data.shareinfo && data.shareinfo.file_size) || 0),   /* 分享总大小（服务端给的，免遍历） */
    dirs: list.filter(function (x) { return x && x.fc === 0 && x.cid; }).map(function (x) { return { name: String(x.n), id: String(x.cid) }; }),
    files: list.filter(function (x) { return x && x.fc === 1 && x.fid; }).map(function (x) { return { name: String(x.n), id: String(x.fid), size: Number(x.s) || 0, ctime: Number(x.t) || 0 }; })
  };
}

/* 递归列出分享里的全部文件（目录 ≤600、文件 ≤800 防失控） */
function sleep(ms) { return new Promise(function (r) { setTimeout(r, ms); }); }

async function shareWalk(sc, rc, sizeLimit) {
  const out = [];
  let title = '', visited = 0;
  const queue = [{ cid: 0, path: '' }];
  while (queue.length) {
    const cur = queue.shift();
    visited++;
    if (visited > 1) await sleep(400);   /* 节流：目录间隔 400ms，降低 115 风控触发概率 */
    const r = await shareSnap(sc, rc, cur.cid);
    if (!title && r.title) title = r.title;
    /* 快速预判（用户要求 2026-12-25）：首个 snap 就带分享总大小 file_size，
     * 超过上限直接中止，不用把整棵分享目录树遍历完（大包以前要拖几分钟到几十分钟）。 */
    if (visited === 1 && Number(sizeLimit) > 0 && r.fileSize > Number(sizeLimit)) {
      const err = new Error('分享总大小 ' + fmtSize(r.fileSize) + ' 超过上限 ' + fmtSize(sizeLimit));
      err.oversize = r.fileSize;
      err.limit = Number(sizeLimit);
      err.title = title;
      throw err;
    }
    r.files.forEach(function (f) { out.push({ name: cur.path ? cur.path + '/' + f.name : f.name, id: f.id, size: f.size, ctime: f.ctime }); });
    /* 用户要求：优先判断「超过 800 个文件」规则 —— 文件数先于目录数上限报错。
     * 2026-12-25：这两条是规则跳过（与超大小上限同级），不是故障 → 加 skip 标记，上层静默处理。 */
    if (out.length > 800) { const e = new Error('分享文件太多（超过 800 个），请手动转存'); e.skip = true; throw e; }
    if (visited > 600) { const e = new Error('分享目录太多，超出处理上限，请手动转存'); e.skip = true; throw e; }
    r.dirs.forEach(function (d) { queue.push({ cid: d.id, path: cur.path ? cur.path + '/' + d.name : d.name }); });
  }
  return { title: title, files: out };
}

function fmtSize(n) {
  n = Number(n) || 0;
  if (n >= 1024 * 1024 * 1024) return (n / 1024 / 1024 / 1024).toFixed(2) + ' GB';
  if (n >= 1024 * 1024) return (n / 1024 / 1024).toFixed(1) + ' MB';
  return Math.round(n / 1024) + ' KB';
}

/* 文件级 ISO 原盘判定（按实际文件名，与分享标题无关）：.iso 扩展名，或 BDMV 目录结构。
 * 用户规则：.m2ts/.mts（BDMV 原盘拆出来的流）与 ISO 一样剔除，走 skipIso 开关（带"要ISO"可豁免）。 */
function isIsoFile(f) {
  const p = String(f && f.name || '');
  return /\.iso$/i.test(p) || /\.m2?ts$/i.test(p) || /(^|\/)BDMV\//i.test(p) || /(^|\/)(INDEX|MOVIEOBJ)\.BDM$/i.test(p);
}

/* 视频文件判定（防投毒白名单）：常见视频容器扩展名；BDMV 原盘结构也算视频类 */
const VIDEO_EXT = /\.(mp4|mkv|avi|mov|wmv|flv|ts|m2ts|mts|mpeg|mpg|mpe|webm|rmvb|rm|vob|m4v|3gp|3g2|ogv|asf|f4v|divx|tp|trp)$/i;
function isVideoFile(f) {
  const p = String(f && f.name || '');
  if (VIDEO_EXT.test(p)) return true;
  if (/(^|\/)BDMV\//i.test(p) || /(^|\/)(INDEX|MOVIEOBJ)\.BDM$/i.test(p)) return true;
  return false;
}

/* TS 视频流判定（用户规则：不保存 .ts）：只匹配 .ts 结尾；.m2ts/.mts 等 BDMV 衍生流不受影响 */
function isTsFile(f) {
  const p = String(f && f.name || '');
  return /\.ts$/i.test(p);
}

/* 文件名是否包含可识别的影视名称：剥掉季集/分辨率/编码等技术标记后，
 * 剩余分词中须有 ≥2 连续字母或 ≥2 连续汉字。全无名（如「2022 - S03E02 - 第2集」）无法归档 */
function hasTitleInName(f) {
  /* 只取文件名本体判定——不能用目录名当片名！
   * shareWalk 把子目录拼进 name（如「痴迷坚果/2026.1080p中英字幕.mp4」），
   * 若看路径，目录名有片名就会放行目录里所有无名的集数文件（漏网之鱼根因）。 */
  let n = String(f && f.name || '').split('/').pop();
  n = n.replace(/\.[a-z0-9]{2,4}$/i, '');
  n = n.replace(/S\d{1,2}E\d{1,3}/gi, ' ');
  /* 集数/季数标记（含英文写法）：EP03 / E05 / Season.02 / Episode.05 / S02 / 第2季 等，
   * 这些不是片名——不剥掉会被当成英文名放行，造成「只有集数」的漏网之鱼 */
  n = n.replace(/\bEP\.?\s*\d{1,3}\b/gi, ' ');
  n = n.replace(/\bE\d{1,3}\b/gi, ' ');
  n = n.replace(/\bSeason\.?\s*\d{1,2}\b/gi, ' ');
  n = n.replace(/\bEpisode\.?\s*\d{1,3}\b/gi, ' ');
  n = n.replace(/\bS\d{1,2}\b/gi, ' ');
  n = n.replace(/第\s*\d+\s*[集话期季部]/g, ' ');
  n = n.replace(/\b(2160|1080|720|480|360)p\b/gi, ' ');
  n = n.replace(/\b(4k|8k|hdr10?\+?|dovi|dv|sdr|10bit|hevc|h26[45]|x26[45]|avc|aac|flac|dts|truehd|atmos|ddp?5?\.?[01]?|ac3|web[-.]?dl|webrip|blu[-.]?ray|remux|hdtv|uhd|nf|dsnp|amzn|flux|blacktv|quickio|dreamhd|bluebird|hdsky|ttg|cee)\b/gi, ' ');
  n = n.replace(/\b(20\d{2}|19\d{2})\b/g, ' ');          // 年份不算名字
  n = n.replace(/\b\d+(\.\d+)?\s*(gb|mb|kb|tb)\b/gi, ' '); // 体积不算名字
  n = n.replace(/杜比|全景声|国英双语|国语|粤语|中英|简繁|双语|特效字幕|简体|繁体|中字|字幕|高码|源码|60帧|30帧|帧率|版本|更新|合集|全集|全\d+集|第[一二三四五六七八九十]+季|修复|DIY|TV版|公映/gi, ' ');
  const tokens = n.split(/[\s._\-—·,，:：;；!！?？【】\[\]（）()「」《》"'“”·]+/).filter(Boolean);
  /* 片名有效性：中英文 + 繁体/日文汉字 + 日文假名 + 韩文 + 西里尔字母，均为刮削软件可识别的语言。
   * 这样「오징어게임.S01E01」「进击の巨人」等外语规整命名不会被误判为无名。 */
  const NAME_RE = /[a-zA-Z]{2,}|[\u4e00-\u9fff]{2,}|[\u3040-\u30ff]{2,}|[\uac00-\ud7af]{2,}|[\u0400-\u04ff]{2,}/;
  const meaningful = tokens.filter(function (t) { return NAME_RE.test(t); });
  return meaningful.length > 0;
}

/* 刮削友好命名判定：字幕组方括号堆砌风格（如 [幻视探寻][07][自赞][4K HDR][字幕 Disney+].mkv）
 * 刮削软件无法识别 → 剔除。判定：去掉所有方括号内容后，主体若还有可识别的片名结构
 * （年份 / SxxExx / 点号分隔英文 / CJK或外文片名）则保留；只剩标点空白则剔除。
 * 这样「【广告】血钻.Blood.Diamond.2006.1080p」这类主体有标准命名的好片不误杀。 */
function isScraperFriendly(f) {
  const name = String(f && f.name || '').split('/').pop();
  const hasBracket = /[\[\]【】［］]/.test(name);
  if (!hasBracket) return true;   // 无方括号：交给 hasTitleInName 判定，这里不拦
  // 去掉方括号及其内容，拿主体
  let body = name.replace(/[\[\]【】［］][^\[\]【】［］]*[\]】］]/g, ' ');
  body = body.replace(/\.[a-z0-9]{2,4}$/i, ' ');   // 去扩展名
  body = body.replace(/[\s._\-—·,，:：]+/g, '');   // 清分隔符
  if (!body) return false;        // 去括号后什么都不剩 → 纯堆砌，剔除
  // 主体须有可识别片名：≥2连续英文/中韩文/日文假名/西里尔，或含年份/集号
  if (/[a-zA-Z]{2,}|[\u4e00-\u9fff]{2,}|[\u3040-\u30ff]{2,}|[\uac00-\ud7af]{2,}|[\u0400-\u04ff]{2,}/.test(body)) return true;
  if (/\d{4}/.test(body)) return true;
  return false;
}

/* 动漫识别（启发式）：关键词（动画/动漫/anime/剧场版）、日文假名（日漫原文）、话数标记（动漫用「话」而电视剧用「集」）。
 * 注意：这里把剧场版也归为动漫，但是否豁免年份由 isAnimeMovie 单独决定。 */
/* 国产动画 IP 关键词库：国漫多为中文名、无日文假名、用 SxxExx 而非「第N话」，
 * 旧规则识别不出会被当真人剧按内容年份剔除。这里列常见国漫专名（尽量用独特专名，
 * 避免「三国/西游」这类真人剧也用的通用词导致误判）。命中 → 视为动漫剧集。 */
const CN_ANIME_IP = /斗罗大陆|绝世唐门|斗破苍穹|完美世界|遮天|凡人修仙传|一人之下|狐妖小红娘|画江湖|秦时明月|天行九歌|熊出没|喜羊羊|猪猪侠|哪吒|大圣归来|大鱼海棠|白蛇缘起|长安三万里|深海|疯狂元素城|灵笼|刺客伍六七|非人哉|罗小黑|十万个冷笑话|尸兄|我叫白小飞|镇魂街|少年歌行|少年白马醉春风|吞噬星空|莽荒纪|雪鹰领主|飞剑问道|武动乾坤|大主宰|元尊|万族之劫|圣墟|光明纪元|超神学院|雄兵连|纳米核心|雏蜂|偃师|少年锦衣卫|猫妖的诱惑|通灵妃|萌妻食神|奶爸的教室|全职高手|魔道祖师|天官赐福|山河令动画|时光代理人|中国奇谭|小妖怪的夏天|三体动画|黑甲|雄狮少年|因子的世界|我们的冬奥|烈阳天道|最强蜗牛|小鲤鱼历险记|虹猫蓝兔|蓝猫淘气|秦时|天宝伏妖录|师兄啊师兄|仙逆|一念永恒|年番|国漫|国产动画|国漫修复|牧神记|沧元图|叶罗丽|精灵梦叶罗丽|巴啦啦小魔仙|开心超人|赛尔号|摩尔庄园|洛克王国/i;
function isAnimeShare(title, files) {
  const text = String(title || '') + ' ' + (files || []).slice(0, 20).map(function (f) { return String(f.name || ''); }).join(' ');
  if (/动漫|動漫|动画|動畫|アニメ|anime|剧场版|劇場版|劇場アニメ/i.test(text)) return true;
  if (/[\u3040-\u30ff]/.test(text)) return true;                 // 日文假名
  if (/第\s*\d+\s*[话話]/.test(text)) return true;                  // 第N话
  if (CN_ANIME_IP.test(text)) return true;                       // 国产动画 IP
  return false;
}

/* 动漫电影（剧场版）识别：剧场版/劇場版/劇場アニメ/映画/theatrical 等。
 * 用户规则：动漫剧集豁免年份校验，但动漫电影（剧场版）不豁免——按出品年份正常筛选。 */
function isAnimeMovie(title, files) {
  const text = String(title || '') + ' ' + (files || []).slice(0, 20).map(function (f) { return String(f.name || ''); }).join(' ');
  if (/剧场版|劇場版|劇場アニメ|劇場电影|映画|theatrical|anime\s*movie|movie版/i.test(text)) return true;
  return false;
}

/* 媒体类型判断：电视剧 vs 电影（启发式）。
 * 电视剧特征：SxxExx、第N集/期、E01、全N集、第N季、日文「第N话」、≥3个连续编号文件。
 * 电影特征：电影/剧场版/movie/映画 等，或无集数标记的单文件。 */
function isTVSeries(title, files) {
  const t = String(title || '');
  const names = (files || []).slice(0, 30).map(function (f) { return String(f && f.name || ''); });
  const text = t + ' ' + names.join(' ');
  if (/S\d{1,2}E\d{1,3}/i.test(text)) return true;
  if (/第\s*\d+\s*[集期话]/i.test(text)) return true;
  if (/\bE\d{1,3}\b/i.test(text)) return true;
  if (/全\d+[集期]/i.test(text)) return true;
  if (/第[一二三四五六七八九十\d]+季/i.test(text)) return true;
  if (/电影|剧场版|劇場版|movie|映画|theatrical/i.test(text)) return false;
  let nums = 0;
  names.forEach(function (n) { if (/^\d{1,3}[-.\s_.]/.test(n) || /[Ee]\d{1,3}/.test(n)) nums++; });
  return nums >= 3;
}

/* 文件名完整性校验（新规则）：每个视频文件名必须含必要识别信息，否则不转存。
 * 电影：片名 + 年份；剧集：片名 + 年份 + 集数季数；动漫剧集豁免年份（沿用第一季年份）。
 * 返回缺失的文件列表（{id,name,missing}），空数组表示都合格。 */
function nameIncomplete(title, files) {
  const animeTv = isAnimeShare(title, files) && !isAnimeMovie(title, files);
  const isTv = isTVSeries(title, files);
  const titleYears = contentYears(title);   // 标题年份可作兜底
  const bad = [];
  (files || []).filter(isVideoFile).forEach(function (f) {
    const fn = String(f.name || '').split('/').pop();   // 只看文件名本体
    const missing = [];
    if (!hasTitleInName(f)) missing.push('片名');
    // 年份：文件名为准，标题兜底；动漫剧集豁免
    const fy = contentYears(fn);
    const hasYear = (fy.length > 0) || (titleYears.length > 0);
    if (!animeTv && !hasYear) missing.push('年份');
    // 集季：剧集（含动漫剧集）必须有 SxxExx / 第N集话 / Exx
    if (isTv && !/S\d{1,2}\s*E\d{1,3}(?!\d)/i.test(fn) && !/第\s*\d+\s*[集话期]/i.test(fn) && !/E\d{1,3}(?!\d)/i.test(fn)) {
      missing.push('集数');
    }
    if (missing.length) bad.push({ id: f.id, name: fn, missing: missing, size: Number(f.size) || 0 });
  });
  return bad;
}

/* 上传日期动态窗口判断：电影≤movieDays天、电视剧≤tvDays天（从今天往前算）。
 * 115 分享接口只有文件时间戳 t（上传/创建时间），u（更新）为空，故统一用 t。
 * ctime=0（拿不到时间戳）时返回 true（无法确定，不误杀）。 */
function withinRecency(ctimeMs, isTv, movieDays, tvDays) {
  const ts = Number(ctimeMs) || 0;
  if (!(ts > 0)) return true;   // 无时间戳不判定
  const days = isTv ? tvDays : movieDays;
  if (!(days > 0)) return true; // 未启用该窗口
  const cutoff = Date.now() - days * 86400000;
  return ts * 1000 >= cutoff;
}

/* 从文本提取影视年份（1960-2049 合理域）：先剥分辨率/体积防误提（2160p 会命中 20\d{2}） */
function yearsInText(s) {
  let t = String(s || '');
  t = t.replace(/\b(2160|1080|720|480|360)p\b/gi, ' ');
  t = t.replace(/\b\d+(\.\d+)?\s*(gb|mb|kb|tb)\b/gi, ' ');
  t = t.replace(/\b\d{3,4}x\d{3,4}\b/gi, ' ');            // 分辨率矩阵 1920x1080
  const m = t.match(/\b(19[6-9]\d|20[0-4]\d)\b/g);         // 1960-2049
  return m ? m.map(Number) : [];
}

/* 取文件的创建/上传年份：优先用 115 返回的时间戳 t（Unix 秒）换算成年；
 * 拿不到时间戳时回退到文件名里的年份（防止接口变更导致全部误杀）。返回 0 表示无法确定。 */
function fileYear(f) {
  const ts = Number(f && f.ctime) || 0;
  if (ts > 0) {
    const y = new Date(ts * 1000).getFullYear();
    if (y >= 1960 && y <= 2049) return y;
  }
  const ys = yearsInText(f && f.name);
  return ys.length ? Math.max.apply(null, ys) : 0;
}

/* 内容年份提取：从标题/文件名里识别作品年份，支持 8 位日期（20250926 → 2025）与独立 4 位年份。
 * 先剥分辨率/体积/8位日期里的月日，避免 2160p、1920x1080 等误提。 */
function contentYears(s) {
  let t = String(s || '');
  t = t.replace(/\b(2160|1080|720|480|360)p\b/gi, ' ');
  t = t.replace(/\b\d+(\.\d+)?\s*(gb|mb|kb|tb)\b/gi, ' ');
  t = t.replace(/\b\d{3,4}x\d{3,4}\b/gi, ' ');
  // 8 位日期 YYYYMMDD → 保留年份四位
  t = t.replace(/\b((?:19[6-9]|20[0-4])\d)(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])\b/g, '$1 ');
  const m = t.match(/\b(19[6-9]\d|20[0-4]\d)\b/g);
  return m ? m.map(Number) : [];
}

/* 逐文件年份校验：
 * 【上传日期 ≥ minYear 是全局硬条件，所有资源都必须满足，动漫也不例外】——取 115 文件时间戳 t。
 * 【内容年份 ≥ minYear】只约束非动漫：以「该文件自己的文件名」年份为准（含 20250926 这种 8 位日期）；
 *   文件名完全无年份时才退回标题年份兜底——避免「2026压制合集」这类标题把包内老片带飞。
 *   动漫剧集豁免内容年份（番剧沿用第一季年份），但动漫电影（剧场版）不豁免。
 * 任一适用维度能确定且 < minYear → 剔除；都确定不了才放行（避免误杀）。 */
function yearBadVideos(title, files, minYear, tmdbYear, recency) {
  if (!(minYear > 0) && !(recency && (recency.movieDays > 0 || recency.tvDays > 0))) return [];
  const animeTv = isAnimeShare(title, files) && !isAnimeMovie(title, files);  // 动漫剧集：豁免内容年份，但仍校验上传日期
  const isTv = isTVSeries(title, files);   // 电视剧 vs 电影 → 决定用哪个动态时间窗
  const titleYears = contentYears(title);
  // TMDB 年份兜底：仅当文本（标题+文件名）都无年份时才有意义，作为虚拟标题年份
  const fallbackYears = titleYears.length ? titleYears : (tmdbYear > 0 ? [tmdbYear] : []);
  const bad = [];
  (files || []).filter(isVideoFile).forEach(function (f) {
    // 上传年份 = ctime 换算（固定年份硬条件，minYear>0 时生效）
    const ts = Number(f && f.ctime) || 0;
    let uploadY = 0;
    if (ts > 0) { const y = new Date(ts * 1000).getFullYear(); if (y >= 1960 && y <= 2049) uploadY = y; }
    let fail = 0;
    let reason = '';
    // 条件0（动态窗口）：电影≤movieDays天、电视剧≤tvDays天（用户规则；与固定年份叠加）
    if (recency && (recency.movieDays > 0 || recency.tvDays > 0) && ts > 0 &&
        !withinRecency(ts, isTv || animeTv, recency.movieDays, recency.tvDays)) {
      fail = uploadY; reason = 'recency';
    }
    // 条件1（固定年份上传硬条件）：上传日期确定且不达标 → 剔除
    else if (minYear > 0 && uploadY > 0 && uploadY < minYear) {
      fail = uploadY;
    } else if (!animeTv) {
      // 条件2（仅非动漫）：内容年份以文件名为准 → 标题 → TMDB兜底
      // 【新上传豁免】文件上传时间在动态窗口内（如今天上传的新集/新压制），
      // 内容年份只反映作品首播年份（如仙逆2023），不应据此剔除新上传的资源。
      const freshUpload = (recency && (recency.movieDays > 0 || recency.tvDays > 0) && ts > 0 &&
                           withinRecency(ts, isTv || animeTv, recency.movieDays, recency.tvDays));
      if (!freshUpload) {
        const fileYs = contentYears(f.name);
        const cy = fileYs.length ? fileYs : fallbackYears;
        const contentY = cy.length ? Math.max.apply(null, cy) : 0;
        if (minYear > 0 && contentY > 0 && contentY < minYear) fail = contentY;
      }
    }
    if (fail) bad.push({ id: f.id, name: String(f.name).split('/').pop(), year: fail, size: Number(f.size) || 0, reason: reason, isTv: isTv });
  });
  return bad;
}

/* 转存分享到目录 pid（默认当前绑定的目标目录），返回 {title, files, size, saved, skipped, skippedSize, skippedNames}
 * url 可传链接文本，或直接传 {share_code, receive_code, skipIso, skipTs, videoOnly, maxShareSize} 对象（多链接逐条调用用）
 * skipIso=false 显式关闭原盘过滤（「要ISO」豁免）；skipTs=false 关闭 TS 过滤；缺省剔除 ISO/BDMV 与 .ts 后转存剩余 */
async function saveShare(url, pid) {
  if (!cfg.cookie) throw new Error('还没有配置 115 Cookie');
  let lk, skip = true;
  if (url && typeof url === 'object' && url.share_code) {
    lk = { share_code: String(url.share_code), receive_code: String(url.receive_code || '') };
    if (url.skipIso === false) skip = false;
  } else {
    const links = parseShareLinks(url);
    if (!links.length) throw new Error('没有识别到 115 分享链接');
    lk = links[0];
  }
  const target = String((url && typeof url === 'object' && url.pid) || cfg.sharePid || cfg.pid || 0);
  // 自动改名：转存前记录目标目录已有文件名（baseline），转存后对比找新增文件
  const _isShareTarget = String(target) === String(cfg.sharePid || '') && !isArchiveTarget(target);
  /* 硬规则（用户要求 2026-12-25）：待归档（磁力离线目录）只进不改名；
   * 只有落点是分享转存目录（且不是待归档）时才允许自动规范化命名。 */
  const autoRename = !!(url && typeof url === 'object' && url.autoRename === true && _isShareTarget && RENAME_ON_SHARE);
  let baselineNames = {};
  if (autoRename) {
    try { (await listTargetFiles(target)).forEach(function (f) { baselineNames[f.name] = 1; }); } catch (e) {}
  }
  const sizeLimit = Number(url && typeof url === 'object' && url.maxShareSize) || 0;
  let walk;
  try {
    walk = await shareWalk(lk.share_code, lk.receive_code, sizeLimit);
  } catch (e) {
    if (e && e.oversize) {   /* 快速预判到的超大分享：与遍历后的超限返回同样的结构 */
      return { title: e.title || '', files: 0, size: 0, saved: 0, skipped: 0,
               skippedNames: [], tsSkipped: 0, tsSkippedSize: 0, tsSkippedNames: [],
               smallSkipped: 0, smallSkippedSize: 0, smallSkippedNames: [], minVidUsed: 0,
               videoOnly: 0, videoOnlySize: 0, videoOnlyNames: [], fmtSkipped: 0,
               yearSkipped: 0, stockDup: 0, noTitle: 0, unfriendly: 0, incomplete: 0,
               oversize: e.oversize, limitUsed: e.limit };
    }
    throw e;
  }
  if (!walk.files.length) throw new Error('分享里没有文件');
  /* 超大包防护（兜底）：file_size 缺失时按遍历出的总大小判断 */
  const totalSize = walk.files.reduce(function (a, f) { return a + (f.size || 0); }, 0);
  if (sizeLimit > 0 && totalSize > sizeLimit) {
    return { title: walk.title, files: 0, size: 0, saved: 0, skipped: 0,
             skippedNames: [], tsSkipped: 0, tsSkippedSize: 0, tsSkippedNames: [],
             smallSkipped: 0, smallSkippedSize: 0, smallSkippedNames: [], minVidUsed: 0,
             videoOnly: 0, videoOnlySize: 0, videoOnlyNames: [], fmtSkipped: 0,
             yearSkipped: 0, stockDup: 0, noTitle: 0, unfriendly: 0, incomplete: 0,
             oversize: totalSize, limitUsed: sizeLimit };
  }
  /* 过滤链：1) skipIso 剔 ISO/BDMV 原盘；2) skipTs 剔 .ts 视频流；3) videoOnly 剔非视频文件（防投毒）。
   * 全部被剔时返回 saved:0，由上层按剔除类型提示跳过 */
  const skipFiles = skip ? walk.files.filter(isIsoFile) : [];
  if (skipFiles.length) {
    walk.files = walk.files.filter(function (f) { return !isIsoFile(f); });   /* 有剔必移（含全 ISO 情况） */
  }
  const skipTs = !(url && typeof url === 'object' && url.skipTs === false);
  let tsFiles = [];
  if (skipTs) {
    tsFiles = walk.files.filter(isTsFile);
    if (tsFiles.length) walk.files = walk.files.filter(function (f) { return !isTsFile(f); });
  }
  /* 小体积视频防护：视频文件低于 minVideoSize（字节，0=不限）直接剔除（样片/花絮/低价值短片） */
  const minVid = Number(url && typeof url === 'object' && url.minVideoSize) || 0;
  let smallFiles = [];
  if (minVid > 0) {
    smallFiles = walk.files.filter(function (f) { return (f.size || 0) < minVid && isVideoFile(f); });
    if (smallFiles.length) {
      const drop = {};
      smallFiles.forEach(function (f) { drop[f.id] = 1; });
      walk.files = walk.files.filter(function (f) { return !drop[f.id]; });
    }
  }
  let voFiles = [];
  if (url && typeof url === 'object' && url.videoOnly === true) {
    voFiles = walk.files.filter(function (f) { return !isVideoFile(f); });
    if (voFiles.length) walk.files = walk.files.filter(isVideoFile);
  }
  /* 只存 MKV/MP4（全局默认）：用户规则——音频、字幕、元数据、图片、及其他视频容器(avi/rmvb/ts/webm...)一律剔除。
   * 默认启用，无论哪个调用方（bot/官方/后台脚本/磁力离线）都只保留 .mkv/.mp4。
   * 仅当显式传 onlyMkvMp4:false 才关闭。 */
  let fmtFiles = [];
  const onlyMkvMp4 = !(url && typeof url === 'object' && url.onlyMkvMp4 === false);
  if (onlyMkvMp4) {
    fmtFiles = walk.files.filter(function (f) { return !/\.(mkv|mp4)$/i.test(String(f && f.name || '')); });
    if (fmtFiles.length) {
      walk.files = walk.files.filter(function (f) { return /\.(mkv|mp4)$/i.test(String(f && f.name || '')); });
    }
  }
  /* 存量去重（文件级，2026-12-25 用户要求优先）：先对照 115 影库目录树存量——
   * 库里已有这一集 → 剔除；新集数放行。放在其他规则（上映日期/年份/命名）之前判断，
   * 已入库的资源直接跳过，不再走后续联网查 TMDB 等开销。 */
  const skipStockDup = !(url && typeof url === 'object' && url.stockDedup === false);
  let stockDupFiles = [];
  if (skipStockDup) {
    const stock = loadStock();
    if (stock && stock.size) {
      stockDupFiles = walk.files.filter(function (f) {
        if (!isVideoFile(f)) return false;
        return stockFingerprintHit(f.name, stock);
      });
      if (stockDupFiles.length) {
        const drop = {};
        stockDupFiles.forEach(function (f) { drop[f.id] = 1; });
        walk.files = walk.files.filter(function (f) { return !drop[f.id]; });
      }
    }
  }
  /* 全部文件都在存量里 → 直接按「存量已有」跳过（整包跳过，不再继续后面的规则） */
  if (!walk.files.length && stockDupFiles.length) {
    log('info', '存量去重：' + stockDupFiles.length + ' 个文件全部已在影库存量中，跳过', walk.title);
    return { title: walk.title, saved: 0, files: 0, size: 0,
             stockDup: stockDupFiles.length,
             stockDupSize: stockDupFiles.reduce(function (a, f) { return a + (f.size || 0); }, 0),
             stockDupSample: stockDupFiles.slice(0, 3).map(function (f) { return String(f.name).split('/').pop(); }),
             skippedNames: [], tsSkipped: 0, tsSkippedSize: 0, tsSkippedNames: [],
             smallSkipped: 0, smallSkippedSize: 0, smallSkippedNames: [],
             videoOnly: 0, fmtSkipped: 0, minVidUsed: 0 };
  }

  /* 年份下限防护（文件级筛选）：逐个视频文件看文件名年份，<minYear 或无年份的老片剔除，
   * 保留达标的视频继续转存（不整包跳过）。动漫豁免（沿用第一季年份）。
   * 结果并入返回值的 yearSkipped/yearSkippedSize/yearFound 供群播报。 */
  let minYear = Number(url && typeof url === 'object' && url.minYear) || 0;

  /* 豆瓣热门模式（严格）：只存「在豆瓣热门片单里」的资源。
   * 1) 片名不在豆瓣热门片单 → 整包跳过；
   * 2) 片单接口失败/空/片名为空 → 无法确认符合规则 → 同样不转存（严格模式）。
   * 3) 在片单里 → 强制年份下限 2026。 */
  const doubanHot = !!(url && typeof url === 'object' && url.doubanHot === true);
  let doubanInfo = null;
  if (doubanHot) {
    try {
      const hot = await LDOUBAN.isHot(walk.title);
      doubanInfo = hot;
      if (hot.reason === 'list-empty' || hot.reason === 'empty-title') {
        log('info', '豆瓣片单不可用/片名为空，无法确认符合规则，不转存：' + (hot.reason || ''), walk.title);
        return {
          title: walk.title, saved: 0, files: 0, size: 0,
          doubanRejected: true, doubanReason: hot.reason || 'unknown',
          skippedNames: [], tsSkipped: 0, tsSkippedSize: 0, tsSkippedNames: [],
          smallSkipped: 0, smallSkippedSize: 0, smallSkippedNames: [],
          videoOnly: 0, fmtSkipped: 0, minVidUsed: 0
        };
      } else if (!hot.hot) {
        log('info', '豆瓣热门过滤：《' + String(walk.title || '').slice(0, 40) + '》不在热门片单，整包跳过', walk.title);
        return {
          title: walk.title, saved: 0, files: 0, size: 0,
          doubanRejected: true, doubanReason: 'not-hot',
          skippedNames: [], tsSkipped: 0, tsSkippedSize: 0, tsSkippedNames: [],
          smallSkipped: 0, smallSkippedSize: 0, smallSkippedNames: [],
          videoOnly: 0, fmtSkipped: 0, minVidUsed: 0
        };
      } else {
        log('info', '豆瓣热门命中：《' + String(walk.title || '').slice(0, 40) + '》→ 片单《' + hot.title + '》' + (hot.rate ? ' ' + hot.rate + '分' : ''), walk.title);
        if (minYear < 2026) minYear = 2026;   // 强制 2026 往后
      }
    } catch (e) {
      log('info', '豆瓣热门判定异常，无法确认符合规则，不转存：' + e.message, walk.title);
      return {
        title: walk.title, saved: 0, files: 0, size: 0,
        doubanRejected: true, doubanReason: 'error',
        skippedNames: [], tsSkipped: 0, tsSkippedSize: 0, tsSkippedNames: [],
        smallSkipped: 0, smallSkippedSize: 0, smallSkippedNames: [],
        videoOnly: 0, fmtSkipped: 0, minVidUsed: 0
      };
    }
  }

  /* 上映日期≤N天【严格模式】（用户规则）：只有「确定符合规则」才转存，否则一律不转存。
   * 联网(TMDB 经影库代理)查真实上映日期：
   *   - TMDB 返回明确上映日期且判定在窗口内 → 转存
   *   - 更新中动漫 → 转存
   *   - 查不到 / 无上映日期 / 接口异常 / 超时 / 明确超期 → 不转存（宁可漏存，不可错存）
   * 另：标题年份明显早于窗口起点（如 1984）→ 兜底拦截，防止 TMDB 误匹配老片。
   * 显式 maxReleaseDays:0 可关闭此规则。 */
  const maxReleaseDays = url && typeof url === 'object' && url.maxReleaseDays !== undefined
    ? Number(url.maxReleaseDays) : 180;
  if (maxReleaseDays > 0) {
    let pass = false, rejectDate = '', rejectReason = '';

    /* 动漫/国漫分支：动漫（含国漫）不看上映日期，按「最近有更新/最近上传」放行。
     * 分享链接没有站点更新时间，用文件上传时间 ctime 近似：取本分享内最大的 ctime（最新上传的文件），
     * 在 maxReleaseDays 窗口内 → 放行；无法确定（ctime=0）或超期 → 不转存（严格，不放宽误杀）。 */
    const animeFiles = (walk.files || []).map(function (f) { return { name: String(f && f.name || '') }; });
    if (isAnimeShare(walk.title, animeFiles)) {
      const ctimes = (walk.files || []).map(function (f) { return Number(f && f.ctime) || 0; }).filter(function (t) { return t > 0; });
      if (ctimes.length) {
        const latest = Math.max.apply(null, ctimes);
        // 115 的 ctime 是秒级时间戳，兼容毫秒
        const tsMs = latest < 1e12 ? latest * 1000 : latest;
        const ageDays = (Date.now() - tsMs) / 86400000;
        if (ageDays >= -7 && ageDays <= maxReleaseDays) {
          pass = true;
          log('info', '动漫/国漫最近更新放行：《' + String(walk.title || '').slice(0, 40) + '》最新上传 ' + Math.floor(ageDays) + ' 天前（窗口 ' + maxReleaseDays + ' 天）', walk.title);
        } else {
          rejectReason = '动漫上传超期（最新文件 ' + Math.floor(ageDays) + ' 天前，超' + maxReleaseDays + '天）';
        }
      } else {
        rejectReason = '动漫无上传时间，无法确认最近更新';
      }
    }

    if (!pass && !rejectReason) {
    try {
      // 分享标题常是完整文件名（如「泥面人.2026.2160p...mkv」），先提取纯片名再联网查，提高匹配率
      let filmName = String(walk.title || '');
      /* 方括号处理：目录树片名都是干净的。分享标题里的方括号可能是真片名（[重案六组.4.全36集].The...）
       * 也可能是广告标签（[豆瓣6.8分]灵气逼人）。若整个标题去掉方括号后没有中文片名，
       * 而方括号内有中文（且不像广告），就用方括号里的中文片名，否则才剥掉。 */
      const brackets = filmName.match(/[\[【《][^\]】》]*[\]】》]/g) || [];
      const outside = filmName.replace(/[\[【《][^\]】》]*[\]】》]/g, ' ');
      let picked = '';
      if (!/[\u4e00-\u9fa5]{2,}/.test(outside)) {
        for (const br of brackets) {
          const inner = br.replace(/^[\[【《]|[\]】》]$/g, '');
          if (/[\u4e00-\u9fa5]{2,}/.test(inner) && !/www|http|豆瓣|字幕|\.com|小组|制作|发布|访问|高清|影视|评分/i.test(inner)) {
            picked = inner.replace(/[.．\s].*$/, '');   // 「重案六组.4.全36集」→「重案六组」
            break;
          }
        }
      }
      if (picked) {
        filmName = picked;
      } else {
        filmName = outside.replace(/^[\s　._]+/, '');
        const zh = filmName.match(/[\u4e00-\u9fa5]{2,}/);
        if (zh) filmName = zh[0];
        else filmName = filmName.replace(/^[\s._]+/, '').replace(/\.(19|20)\d{2}.*$/i, '').replace(/\.[a-z0-9]{2,4}$/i, ''); // 英文：去年份及之后
      }
      let rel = await LYK.tmdbRecentOk(filmName, maxReleaseDays);
      /* 影库未配置（reason=无配置）→ 用 TMDB 官方 API（libtmdb，已配 token+代理）兜底查上映日期 */
      if (rel && rel.reason === '无配置' && LTMDB.enabled()) {
        try {
          const lt = await LTMDB.lookup(filmName);
          if (lt && lt.date) rel = { ok: true, reason: 'TMDB直连', date: lt.date };
        } catch (e) {}
      }

      // 【严格】放行依据（不依赖 rel.ok 缓存结论，现场重算/现场判定）：
      //   ① 连载中动漫（reason='更新中动漫' 且 isAnime）→ 放行：ongoing 即"最近仍在更新"，符合动漫规则
      //   ② 电影/剧集：明确 date + 现场重算在窗口内 → 放行
      //   其余（无日期/异常/无结果/超期/未来异常日期）→ 不转存
      const hasDate = !!(rel && /^\d{4}-\d{2}-\d{2}/.test(rel.date || ''));
      // 连载动漫也必须有明确日期才放行——无日期的不能仅凭 ongoing 标记放行，防误标漏网
      const isOngoingAnime = !!(rel && rel.reason === '更新中动漫' && rel.isAnime === true && hasDate);
      if (isOngoingAnime) {
        pass = true;
        rejectDate = rel.date || '';
        log('info', '连载中动漫放行：《' + String(walk.title || '').slice(0, 40) + '》（TMDB 标记 ongoing）', walk.title);
      } else if (hasDate) {
        const ts = Date.parse(String(rel.date).slice(0, 10) + 'T00:00:00+08:00');
        const now = Date.now();
        const cutoff = now - maxReleaseDays * 86400000;
        const inWindow = ts >= cutoff && ts <= now + 7 * 86400000;  // 未来>7天视为异常，不放行
        if (inWindow) {
          pass = true;
          rejectDate = rel.date;
          log('info', '上映日期确认符合：《' + String(walk.title || '').slice(0, 40) + '》' + rel.date + '（现场重算·窗口内）', walk.title);
        } else {
          rejectReason = '上映日期超期（' + rel.date + '，现场重算）';
        }
      } else {
        rejectReason = '无法确认上映日期（' + (rel && rel.reason ? rel.reason : '无结果') + '）';
      }

      /* 标题年份兜底（仅拦截，不放行）：标题年份明显早于窗口起点 → 老片，拦截。
       * 触发时机：① TMDB 说符合（防误匹配老片）② TMDB 查不到/无法确认（本地年份作可靠证据）。
       * 连载中动漫豁免：首播年份老但仍在更新（如"一拳超人 2015"第3季2025），不能被年份兜底误杀。 */
      if (!isOngoingAnime && (pass || /无法确认/.test(rejectReason))) {
        const titleYears = (String(walk.title || '').match(/\b(19[6-9]\d|20[0-2]\d)\b/g) || []).map(Number);
        const titleYear = titleYears.length ? Math.max.apply(null, titleYears) : 0;
        const cutoffYear = new Date(Date.now() - maxReleaseDays * 86400000).getFullYear();
        if (titleYear > 0 && titleYear < cutoffYear) {
          pass = false;
          rejectDate = String(titleYear);
          rejectReason = titleYear + '年超期（标题年份兜底）';
        }
      }
    } catch (e) {
      pass = false;
      rejectReason = '上映日期判定异常（' + e.message + '）';
    }
    }  // end if (!pass && !rejectReason) —— 非动漫才走 TMDB 上映日期判断
    if (!pass) {
      log('info', '上映日期严格过滤：《' + String(walk.title || '').slice(0, 40) + '》' + (rejectDate || '-') + '（' + rejectReason + '），不转存', walk.title);
      return {
        title: walk.title, saved: 0, files: 0, size: 0,
        releaseRejected: true, releaseDate: rejectDate, releaseReason: rejectReason,
        skippedNames: [], tsSkipped: 0, tsSkippedSize: 0, tsSkippedNames: [],
        smallSkipped: 0, smallSkippedSize: 0, smallSkippedNames: [],
        videoOnly: 0, fmtSkipped: 0, minVidUsed: 0
      };
    }
  }

  // 动态时间窗：电影≤movieDays天、电视剧≤tvDays天（0=不启用）。
  // 【存量对照豁免规则】对照115存量目录树：库里已有的片 → 正常执行时间窗+年份规则；
  // 库里没有的片 → 豁免时间窗(minYear/movieDays/tvDays)，只要其他规则(ISO/TS/小体积/命名/去重/1TB)符合就保存。
  const recency = {
    movieDays: Number(url && typeof url === 'object' && url.movieDays) || 0,
    tvDays: Number(url && typeof url === 'object' && url.tvDays) || 0
  };
  let filmInStock = url && typeof url === 'object' && url.stockDedup === false ? true : isFilmInStock(walk.title);
  if (!filmInStock && !doubanHot) {
    // 存量里没有这部片 → 豁免365天时间窗 + 年份下限（豆瓣热门模式下不豁免：严格2026往后）
    log('info', '存量对照：库中没有《' + String(walk.title || '').slice(0, 40) + '》，豁免365天与年份下限，按其他规则保存', walk.title);
    recency.movieDays = 0; recency.tvDays = 0;
    minYear = 0;
  }
  let yearFiles = [];
  let yearFound = [];
  let recencySkipped = 0;
  if (minYear > 0 || recency.movieDays > 0 || recency.tvDays > 0) {
    // TMDB 兜底：仅当标题+所有文件名都无年份时才查；失败/超时/续作一律返回 null 不影响判定
    let tmdbYear = 0;
    const textHasYear = contentYears(walk.title).length > 0 || walk.files.some(function (f) { return contentYears(f.name).length > 0; });
    if (minYear > 0 && !textHasYear && LTMDB.enabled()) {
      try { tmdbYear = await LTMDB.yearFor(walk.title); } catch (e) { tmdbYear = 0; }
      if (tmdbYear) log('info', 'TMDB 兜底年份 ' + tmdbYear + '（文本无年份）', walk.title);
    }
    yearFiles = yearBadVideos(walk.title, walk.files, minYear, tmdbYear, recency);
    if (yearFiles.length) {
      const drop = {};
      yearFiles.forEach(function (b) {
        drop[b.id] = 1;
        if (b.reason === 'recency') recencySkipped++;
        else if (b.year > 0 && yearFound.indexOf(b.year) < 0) yearFound.push(b.year);
      });
      walk.files = walk.files.filter(function (f) { return !drop[f.id]; });
    }
  }
  /* 无名文件防护（文件级剔除）：视频文件名不含影视名称（如「24(1).mkv」「E35.mp4」）→ 剔除，
   * 有名字的照常转存。与其他规则同为「且」关系：每条各剔各的，剩下的同时满足全部条件。
   * 判定只看视频文件——封面/说明等非视频文件不参与。全无名时 walk.files 变空，交末尾统一跳过。 */
  const skipNoTitle = !(url && typeof url === 'object' && url.skipNoTitle === false);
  const videoPool = walk.files.filter(isVideoFile);
  let noTitleFiles = [];
  if (skipNoTitle) {
    noTitleFiles = videoPool.filter(function (f) { return !hasTitleInName(f); });
    if (noTitleFiles.length) {
      const drop = {};
      noTitleFiles.forEach(function (f) { drop[f.id] = 1; });
      walk.files = walk.files.filter(function (f) { return !drop[f.id]; });
    }
  }
  /* 刮削友好命名防护（文件级剔除）：纯方括号堆砌（去括号后无片名结构）→ 剔除，
   * 刮削软件识别不了。带方括号但主体有标准命名的好片保留。 */
  const skipUnfriendly = !(url && typeof url === 'object' && url.scraperFriendly === false);
  let unfriendlyFiles = [];
  if (skipUnfriendly) {
    unfriendlyFiles = walk.files.filter(function (f) { return isVideoFile(f) && !isScraperFriendly(f); });
    if (unfriendlyFiles.length) {
      const drop = {};
      unfriendlyFiles.forEach(function (f) { drop[f.id] = 1; });
      walk.files = walk.files.filter(function (f) { return !drop[f.id]; });
    }
  }
  /* 文件名完整性防护（新规则，文件级剔除）：电影文件名须有片名+年份；剧集须有片名+年份+集季；
   * 动漫剧集豁免年份。缺任一项 → 剔除（symedia 无法精确刮削）。 */
  const skipIncomplete = !(url && typeof url === 'object' && url.nameComplete === false);
  let incompleteFiles = [];
  if (skipIncomplete) {
    incompleteFiles = nameIncomplete(walk.title, walk.files);
    if (incompleteFiles.length) {
      const drop = {};
      incompleteFiles.forEach(function (b) { drop[b.id] = 1; });
      walk.files = walk.files.filter(function (f) { return !drop[f.id]; });
    }
  }
  const skippedSize = skipFiles.reduce(function (a, f) { return a + (f.size || 0); }, 0);
  const tsSize = tsFiles.reduce(function (a, f) { return a + (f.size || 0); }, 0);
  const smallSize = smallFiles.reduce(function (a, f) { return a + (f.size || 0); }, 0);
  const voSize = voFiles.reduce(function (a, f) { return a + (f.size || 0); }, 0);
  const ret = {
    title: walk.title,
    savedNames: walk.files.slice(0, 60).map(function (f) { return String(f.name || '').split('/').pop(); }), // 实际转存文件名（供群播报列出明细）
    recencyExempt: !filmInStock,   // 去重优先：库中没有→豁免365天时间窗（供群播报）
    saved: 0,                 // 初始化：所有提前返回（全部被过滤）都为 0，避免 undefined 被误判为"转存成功"
    files: walk.files.length,
    size: walk.files.reduce(function (a, f) { return a + (f.size || 0); }, 0),
    saved: 0,
    skipped: skipFiles.length,
    skippedSize: skippedSize,
    skippedNames: skipFiles.slice(0, 3).map(function (f) { return String(f.name).split('/').pop(); }),
    tsSkipped: tsFiles.length,
    tsSkippedSize: tsSize,
    tsSkippedNames: tsFiles.slice(0, 3).map(function (f) { return String(f.name).split('/').pop(); }),
    smallSkipped: smallFiles.length,
    smallSkippedSize: smallSize,
    smallSkippedNames: smallFiles.slice(0, 3).map(function (f) { return String(f.name).split('/').pop(); }),
    minVidUsed: minVid,
    fmtSkipped: fmtFiles.length,
    fmtSkippedNames: fmtFiles.slice(0, 5).map(function (f) { return String(f.name).split('/').pop(); }),
    videoOnly: voFiles.length,
    videoOnlySize: voSize,
    videoOnlyNames: voFiles.slice(0, 3).map(function (f) { return String(f.name).split('/').pop(); }),
    yearSkipped: yearFiles.length,
    yearSkippedSize: yearFiles.reduce(function (a, b) { return a + (b.size || 0); }, 0),
    yearSkippedNames: yearFiles.slice(0, 3).map(function (b) { return b.name; }),
    yearFound: yearFound.slice(0, 5),
    yearNoYear: yearFiles.filter(function (b) { return b.year === 0; }).length,
    minYearUsed: minYear,
    recencySkipped: recencySkipped,
    recencyIsTv: isTVSeries(walk.title, walk.files),
    recencyMovieDays: recency.movieDays,
    recencyTvDays: recency.tvDays,
    stockDup: stockDupFiles.length,
    stockDupSize: stockDupFiles.reduce(function (a, f) { return a + (f.size || 0); }, 0),
    stockDupSample: stockDupFiles.slice(0, 3).map(function (f) { return String(f.name).split('/').pop(); }),
    noTitle: noTitleFiles.length,
    noTitleSize: noTitleFiles.reduce(function (a, f) { return a + (f.size || 0); }, 0),
    noTitleSample: noTitleFiles.slice(0, 2).map(function (f) { return String(f.name).split('/').pop(); }),
    unfriendly: unfriendlyFiles.length,
    unfriendlySize: unfriendlyFiles.reduce(function (a, f) { return a + (f.size || 0); }, 0),
    unfriendlySample: unfriendlyFiles.slice(0, 2).map(function (f) { return String(f.name).split('/').pop(); }),
    incomplete: incompleteFiles.length,
    incompleteSize: incompleteFiles.reduce(function (a, f) { return a + (f.size || 0); }, 0),
    incompleteSample: incompleteFiles.slice(0, 3).map(function (f) { return f.name + '（缺' + f.missing.join('、') + '）'; })
  };
  if (!walk.files.length) return ret;   /* 全部被过滤（原盘/非视频/旧片/无名）：不转存 */
  let saved = 0;
  for (let i = 0; i < walk.files.length; i += 180) {
    if (i > 0) await sleep(2000);   /* 节流：转存批次间隔 2s */
    const ids = walk.files.slice(i, i + 180).map(function (f) { return f.id; }).join(',');
    const form = new URLSearchParams({ share_code: lk.share_code, receive_code: lk.receive_code || '', file_id: ids, cid: target });
    const res = await raw('https://webapi.115.com/share/receive', { method: 'POST', headers: Object.assign({ 'Content-Type': 'application/x-www-form-urlencoded' }, shareHeaders()), body: form.toString() });
    let j;
    try { j = parseJson(res.text); } catch (e) { throw new Error('转存返回异常（HTTP ' + res.status + '）'); }
    if (!j || j.state !== true) throw new Error((j && (j.error || j.error_msg)) || '转存失败（HTTP ' + res.status + '）');
    saved += Number(j.data && j.data.recv_file_count) || 0;
  }
  ret.saved = saved;
  // 保存成功 → 登记到本地增量存量（与目录树存量一起用于后续去重）
  if (saved > 0) { try { addToLocalStock(walk.title, walk.files); } catch (e) {} }
  /* 转存后自动规范化命名（与 Symedia 分工）：
   * 只改「文件名还保持转存时原样」的文件——若 Symedia 已抢先改名/移动，原文件名不在目录里，自动跳过不碰。
   * 转存的文件原始名 = walk.files（过滤后的那一批）的 name，已存进 transferredNames。 */
  if (autoRename && saved > 0) {
    const transferredNames = {};
    walk.files.forEach(function (f) { transferredNames[String(f.name).split('/').pop()] = 1; });
    try {
      await sleep(300);   // 仅等 300ms 让 115 落库，尽量抢在 Symedia 前
      const nowFiles = await listTargetFiles(target);
      // 关键保护：只处理「名字还是转存原样」且「不是 baseline 已有」的文件
      const fresh = nowFiles.filter(function (f) {
        return transferredNames[f.name] && !baselineNames[f.name];
      });
      const renameOps = LRENAME.normalizeWithDedup(fresh);
      if (renameOps.length) {
        const rr = await LRENAME.batchRename(renameOps, cfg.cookie);
        ret.renamed = rr.ok;
        ret.renameFailed = rr.failed;
        log('info', '转存后自动改名 ' + rr.ok + ' 个（失败 ' + rr.failed + '，跳过Symedia已处理 ' + (fresh.length - renameOps.length) + '）', walk.title);
      }
    } catch (e) {
      log('warn', '自动改名异常（不影响转存）：' + e.message, walk.title);
    }
  }
  return ret;
}

/* ---------------- 监控主流程 ---------------- */

function hashOf(magnet) {
  const m = /btih:([a-z0-9]+)/i.exec(String(magnet || ''));
  return m ? m[1].toLowerCase() : '';
}

/* 清洗种子名作为离线文件夹名(dn)：去掉开头的广告/网址标签块，保留片名+集数+版本。
 * 例：【高清剧集网发布 www.QQHDTV.com】光阴之外[第01-02集][国语].1080p  →  光阴之外[第01-02集][国语].1080p
 * 只删开头的标签块与独立网址，不碰片名主体，避免误伤。 */
function cleanSeedName(name) {
  let s = String(name || '').trim();
  // 反复删除开头的【...】/[...]/《...》标签块（多为发布站广告/网址）
  let prev;
  do {
    prev = s;
    s = s.replace(/^[\s　]*(?:【[^】]*】|\[[^\]]*\]|《[^》]*》)\s*/, '');
  } while (s !== prev);
  // 删除残留的独立网址（www.xxx.com / http(s)://xxx）
  s = s.replace(/\bwww\.[\w.-]+\.[a-z]{2,}\b/gi, ' ')
       .replace(/https?:\/\/\S+/gi, ' ')
       .replace(/\s{2,}/g, ' ')
       .trim();
  return s || String(name || '').trim();
}

function withDn(link, name) {
  if (!link) return '';
  if (/[?&]dn=/i.test(link) || !name) return link;
  return link + (link.indexOf('?') >= 0 ? '&' : '?') + 'dn=' + encodeURIComponent(cleanSeedName(name));
}

function codeOf(r) {
  const m = String(r.mv || r.aurl || '').match(/\/mv\/(\d+)/);
  return String(r.idcode || r.doub_id || (m ? m[1] : '') || r.id || '');
}

/* 识别 ISO 原盘种子：名字里带 .iso / 独立 ISO 标记 / 「原盘」字样 */
function isIsoSeed(s) {
  const nm = String(s && (s.zname || s.name) || '');
  return /\.iso($|[.\s_-])/i.test(nm) || /(^|[.\s_-])iso([.\s_-]|$)/i.test(nm) || nm.indexOf('原盘') >= 0;
}

/* 判断种子是否 .ts 视频流（用户规则：不离线 .ts） */
function isTsSeed(s) {
  const nm = String(s && (s.zname || s.name) || '');
  return /\.ts($|[.\s_-])/i.test(nm) && !/\.m2?ts/i.test(nm);   // .ts 结尾，但排除 .m2ts/.mts
}

/* 候选排序：彻底剔除 ISO 原盘与 .ts 视频流，再按体积降序。
 * 用户规则：ISO/ts 一律不离线，不再「全是ISO时保留ISO」。 */
function rankSeeds(pool) {
  let list = (pool || []).slice();
  const usable = list.filter(function (s) { return !isIsoSeed(s) && !isTsSeed(s); });
  list = usable;   // 可能为空 → 该片不离线
  return list.sort(function (a, b) {
    const qa = seedQualityScore(a), qb = seedQualityScore(b);
    if (qa !== qb) return qb - qa;
    return sizeOf(b) - sizeOf(a);
  });
}

/* 版本优选（用户规则 2026-12-21）：4K/高分辨率、HDR/Dolby Vision、高码/REMUX 优先，再按体积降序 */
function seedQualityScore(s) {
  const nm = String((s && (s.zname || s.name)) || '').toUpperCase();
  let sc = 0;
  if (/(?:4320|2160)P|\b4K\b|\b8K\b/.test(nm)) sc += 1000;
  else if (/1080P/.test(nm)) sc += 800;
  else if (/720P/.test(nm)) sc += 600;
  else if (/480P|360P/.test(nm)) sc += 300;
  if (/DOVI|DOLBY[ ._-]*VISION|\bDV\b/.test(nm)) sc += 120;
  else if (/HDR10\+?|\bHDR\b/.test(nm)) sc += 100;
  if (/REMUX/.test(nm)) sc += 40;
  if (/BLU-?RAY|蓝光/.test(nm)) sc += 20;
  if (/高码|高码率|高帧|高帧率|60帧|\bHQ\b/.test(nm)) sc += 30;
  return sc;
}

function sizeOf(s) {
  const m = /([\d.]+)\s*(GB|MB|TB|KB)/i.exec(String(s && s.zsize || ''));
  if (!m) return 0;
  return parseFloat(m[1]) * (/(TB)/i.test(m[2]) ? 1024 * 1024 * 1024 : (/(GB)/i.test(m[2]) ? 1024 * 1024 : (/(KB)/i.test(m[2]) ? 1024 : 1)));
}

/* 种子体积（统一换算成 MB）。解析不出 → 0（调用方按“未知放行”处理）。 */
function seedSizeMB(s) {
  const m = /([\d.]+)\s*(TB|GB|MB|KB)/i.exec(String(s && s.zsize || ''));
  if (!m) return 0;
  const v = parseFloat(m[1]) || 0;
  const u = m[2].toUpperCase();
  return u === 'TB' ? v * 1024 * 1024 : u === 'GB' ? v * 1024 : u === 'KB' ? v / 1024 : v;
}

function pickBest(seeds) {
  return rankSeeds(seeds)[0] || null;
}

function pruneSeen() {
  pruneDoneCov();
  const keys = Object.keys(cfg.seen);
  if (keys.length <= MAX_SEEN) return;
  keys.sort(function (a, b) { return cfg.seen[a] - cfg.seen[b]; });
  keys.slice(0, keys.length - MAX_SEEN).forEach(function (k) {
    delete cfg.seen[k];
    if (cfg.seenEzt) delete cfg.seenEzt[k];
    /* doneCov 不随 seen 删除：即使已处理记录被裁掉，已下过的集也不该被重复提交 */
  });
}
/* 已提交集覆盖表上限（保留最近 2000 部作品）；不随 seen 裁剪，避免已下过的集被重复提交 */
function pruneDoneCov() {
  const keys = Object.keys(cfg.doneCov || {});
  if (keys.length <= 2000) return;
  keys.sort(function (a, b) { return ((cfg.doneCov[a] && cfg.doneCov[a].at) || 0) - ((cfg.doneCov[b] && cfg.doneCov[b].at) || 0); });
  keys.slice(0, keys.length - 2000).forEach(function (k) { delete cfg.doneCov[k]; });
}

/* 已提交集覆盖：同一作品出现新集后重新处理时，只补没下过的集，已下过的集不再重复提交。
 * cfg.doneCov[code] = { ranges: [[season, from, to], ...], keys: [组key...], all: [season...] } */
function doneCovOf(code) {
  cfg.doneCov = cfg.doneCov || {};
  let d = cfg.doneCov[code];
  if (!d) d = cfg.doneCov[code] = { ranges: [], keys: [], all: [] };
  d.ranges = d.ranges || []; d.keys = d.keys || []; d.all = d.all || [];
  return d;
}
function doneCovHas(d, season, ep) {
  if (!d) return false;
  if ((d.all || []).indexOf(season) >= 0) return true;
  const rs = d.ranges || [];
  for (let i = 0; i < rs.length; i++) { const r = rs[i]; if (r[0] === season && ep >= r[1] && ep <= r[2]) return true; }
  return false;
}
function doneCovMark(code, info, key) {
  if (!info) return;
  const d = doneCovOf(code);
  d.at = Date.now();
  if (key && d.keys.indexOf(key) < 0) d.keys.push(key);
  if (info.kind === 'single') {
    if (!doneCovHas(d, info.season, info.from)) d.ranges.push([info.season, info.from, info.from]);
  } else if ((info.kind === 'range' || info.kind === 'full') && info.to >= info.from && info.from > 0) {
    d.ranges.push([info.season, info.from, info.to]);
  } else if (info.kind === 'full') {
    if (d.all.indexOf(info.season) < 0) d.all.push(info.season);
  }
}
/* 记已处理并同步“已看到的资源行时间”（ezt，秒）；无 ezt 时用当前时间兜底，防止重复触发 */
function markSeenProcessed(code, ezt) {
  cfg.seen[code] = Date.now();
  cfg.seenEzt = cfg.seenEzt || {};
  const cur = Number(cfg.seenEzt[code]) || 0;
  const e = Number(ezt) || 0;
  cfg.seenEzt[code] = Math.max(cur, e || Math.floor(Date.now() / 1000));
}

/* 从 doneCov 里扣掉某组的覆盖（该组下载失败/放弃时调用：清除“已提交”标记，使该集以后能被重新选中） */
function doneCovSubtract(code, key, info) {
  const d = cfg.doneCov && cfg.doneCov[code];
  if (!d) return;
  if (key) d.keys = (d.keys || []).filter(function (k) { return k !== key; });
  if (!info) return;
  const season = info.season;
  const lo = info.from > 0 ? info.from : 0;
  const hi = info.to >= info.from ? info.to : (info.kind === 'single' ? info.from : 0);
  if (!(lo > 0 && hi >= lo)) {
    if (info.kind === 'full') {   // 覆盖范围未知（没有“全N集”）
      d.all = (d.all || []).filter(function (s) { return s !== season; });
      d.ranges = (d.ranges || []).filter(function (r) { return r[0] !== season; });
    }
    return;
  }
  const out = [];
  (d.ranges || []).forEach(function (r) {
    if (r[0] !== season || r[2] < lo || r[1] > hi) { out.push(r); return; }
    if (r[1] < lo) out.push([r[0], r[1], lo - 1]);
    if (r[2] > hi) out.push([r[0], hi + 1, r[2]]);
  });
  d.ranges = out;
}

/* 观察失败且换源用尽：清掉该集覆盖/本次 hash，删除 115 失败任务（尽力），重新排队让下一轮再试。
 * 失败黑名单累计 3 次后会挡住，避免无限重试。 */
async function requeueFailedEpisode(w) {
  if (!w) return;
  try { doneCovSubtract(w.code, w.ep, w.info); } catch (e) {}
  /* 撤销提交时登记的本地存量指纹（否则“存量已有”会把这次重试挡住） */
  try {
    const names = [];
    if (w.pickedName) names.push({ name: w.pickedName });
    removeFromLocalStock(w.title, names);
  } catch (e) {}
  let byHash = {};
  try {
    const j = await taskLists();
    ((j && j.tasks) || []).forEach(function (t) { if (t && t.info_hash) byHash[String(t.info_hash).toLowerCase()] = t; });
  } catch (e) { /* 列表拿不到也继续尝试 */ }
  let delFail = 0;
  for (const h of (w.hashes || [])) {
    const t = byHash[h];
    if (t && taskFailed(t)) {
      let ok = false;
      try { ok = await deleteTaskByHash(h); } catch (e) {}
      if (!ok) delFail++;
    }
    if (cfg.hashes) delete cfg.hashes[h];
    if (cfg.failSeenHash) delete cfg.failSeenHash[h];
  }
  const code = String(w.code || '');
  if (!code) return;
  cfg.retry = cfg.retry || [];
  if (!cfg.retry.some(function (x) { return String(x.code) === code; })) {
    cfg.retry.push({ code: code, title: String(w.title || code), tries: 1, at: Date.now(), ezt: 0, day: w.day });
  }
  if (delFail) log('warn', '清理 115 失败任务未全部成功（' + delFail + ' 个），重试时可能提示已存在，稍后再核对', w.title);
  log('warn', '该集离线失败且无可换源，已清除“已提交”覆盖并重新排队重试', w.title);
}

/* 续跑队列上限：最多保留 200 部（每部每轮最多提交 maxEpisodesPerTitle 个） */
function prunePending() {
  const keys = Object.keys(cfg.pendingTitles || {});
  if (keys.length <= 200) return;
  keys.sort(function (a, b) { return ((cfg.pendingTitles[a] || {}).at || 0) - ((cfg.pendingTitles[b] || {}).at || 0); });
  keys.slice(0, keys.length - 200).forEach(function (k) { delete cfg.pendingTitles[k]; });
}

function pruneHashes() {
  const keys = Object.keys(cfg.hashes);
  if (keys.length <= MAX_HASHES) return;
  keys.sort(function (a, b) { return cfg.hashes[a] - cfg.hashes[b]; });
  keys.slice(0, keys.length - MAX_HASHES).forEach(function (k) { delete cfg.hashes[k]; });
}

/* 月度额度：按自然月统计已提交离线的磁力次数（hashes 的时间戳）。
 * cfg.monthlyQuota = { "2026-12": { count: N, warned: bool } }，独立于 hashes 裁剪。 */
function monthKey() { const d = new Date(); return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0'); }
function quotaState() {
  cfg.monthlyQuota = cfg.monthlyQuota || {};
  const mk = monthKey();
  if (!cfg.monthlyQuota[mk]) cfg.monthlyQuota[mk] = { count: 0, warned: false };
  return cfg.monthlyQuota[mk];
}
/* 是否还能提交离线（额度未超额）。超额时返回 false 并提示。 */
function quotaOK(tag) {
  const q = quotaState();
  if (q.count >= MONTHLY_QUOTA) {
    if (!q.exhausted) { q.exhausted = true; saveSoon(); log('warn', '本月磁力离线额度已用尽（' + q.count + '/' + MONTHLY_QUOTA + '），停止提交，下月自动恢复', ''); }
    return false;
  }
  if (q.count >= MONTHLY_QUOTA * MONTHLY_WARN && !q.warned) {
    q.warned = true; saveSoon(); log('warn', '本月磁力离线额度已用 ' + q.count + '/' + MONTHLY_QUOTA + '（90%），请注意额度', '');
    notify('quota_warn', { count: q.count, quota: MONTHLY_QUOTA });
  }
  if (tag) log('info', '月度额度 ' + q.count + '/' + MONTHLY_QUOTA + (quotaLeft !== null ? ' · 115剩余 ' + quotaLeft + '/' + ((cfg.cloudQuota && cfg.cloudQuota.total) || '?') : '') + ' · ' + String(tag).slice(0, 30), '');
  return true;
}
/* 成功提交一次离线后调用，累计额度 */
function quotaInc() {
  const q = quotaState();
  q.count++;
  /* 记录“自上次额度快照以来本地提交了几次”，供 detectQuotaLeak 对比外部消耗 */
  if (cfg && cfg.quotaTrack) cfg.quotaTrack.localAdds = (Number(cfg.quotaTrack.localAdds) || 0) + 1;
  saveSoon();
}

/* 额度异常监控（2026-12-21 加入）：
 * 115 剩余配额每次 tick 快照一次。若两次快照之间消耗的次数明显多于本地提交数，
 * 说明有外部客户端（手机 App / 其它工具 / 别的实例）在往同一个账号提交离线任务。
 * 这类提交会绕过本服务的类型、集数、存量、日本动漫等全部规则，也会悄悄烧掉月度额度。 */
const QUOTA_LEAK_TOLERANCE = 3;   // 允许的误差（换源、重试、并发等）
function detectQuotaLeak(qi) {
  if (!qi || !Number.isFinite(Number(qi.quota))) return;
  const now = Date.now();
  const prev = cfg.quotaTrack;
  if (!prev || !Number.isFinite(Number(prev.quota))) {
    cfg.quotaTrack = { quota: Number(qi.quota), at: now, localAdds: 0 };
    return;
  }
  const used = Number(prev.quota) - Number(qi.quota);
  const local = Number(prev.localAdds) || 0;
  if (used > 0 && used > local + QUOTA_LEAK_TOLERANCE) {
    const extra = used - local;
    const mins = Math.max(0, Math.round((now - (Number(prev.at) || now)) / 60000));
    const msg = '额度异常消耗：剩余 ' + prev.quota + '→' + qi.quota + '（-' + used + '），本服务只提交 ' + local
      + ' 次，多出 ' + extra + ' 次（间隔 ' + mins + ' 分钟）；疑似外部客户端在提交离线';
    log('warn', msg, '');
    try { notify('quota_leak', { title: '额度异常消耗', reason: msg, used: used, local: local, extra: extra, from: prev.quota, to: Number(qi.quota) }); } catch (e) {}
  }
  cfg.quotaTrack = { quota: Number(qi.quota), at: now, localAdds: 0 };
}

/* 失败片黑名单：同一片（片名|年份|集号指纹）累计失败达 FAIL_LIMIT 次 → 拉黑 FAIL_BLACKLIST_DAYS 天，
 * 期间不再提交/换源该片，避免反复失败耗离线额度。 */
function failBL() { cfg.failBlacklist = cfg.failBlacklist || {}; return cfg.failBlacklist; }
function cleanFailBL() {
  const bl = failBL(), now = Date.now();
  for (const k of Object.keys(bl)) { if (now - (bl[k].at || 0) > FAIL_BLACKLIST_DAYS * 86400000) delete bl[k]; }
}
function failBLKey(name) {
  // 片名 + 集号做 key，确保按集拉黑不误伤整片。
  // stockNorm 会删掉"第N集"，所以必须额外提取集号拼上。
  let s = String(name || '');
  let ep = '';
  const m = /\bS(\d{1,2})\s*E(\d{1,3})\b/i.exec(s) || /第\s*(\d{1,3})\s*集/.exec(s);
  if (m) ep = '|' + (m[1] !== undefined && m[2] !== undefined ? 'S' + String(+m[1]).padStart(2, '0') + 'E' + String(+m[2]).padStart(2, '0') : 'E' + String(+(m[1] || 0)).padStart(2, '0'));
  const base = stockNorm(s) || s.slice(0, 60).toLowerCase();
  return base + ep;
}
function recordFail(name) {
  if (!name) return;
  const bl = failBL(), k = failBLKey(name), now = Date.now();
  if (!bl[k]) bl[k] = { n: 0, at: now };
  bl[k].n++; bl[k].at = now;
  if (bl[k].n >= FAIL_LIMIT && !bl[k].blocked) {
    bl[k].blocked = true;
    log('warn', '失败片拉黑（' + bl[k].n + '次失败，' + FAIL_BLACKLIST_DAYS + '天内不再提交）：' + String(name).slice(0, 40), '');
    notify('fail_blacklist', { name: String(name).slice(0, 60), count: bl[k].n });
  }
  saveSoon();
}
function isBlacklisted(name) {
  const bl = failBL(), k = failBLKey(name);
  const e = bl[k];
  return !!(e && e.blocked && (Date.now() - (e.at || 0) <= FAIL_BLACKLIST_DAYS * 86400000));
}

/* 上映日期判断（磁力离线规则）：只离线最近 releaseDays 天内上映的影视。
 * 数据来源：详情接口的 release（如「2026-11-20(中国大陆)」）/ years（如「2026」）。
 * 返回 { ok, date, year, unknown }：
 *   ok=true 上映在窗口内；unknown=true 无法确定日期（放行，避免误杀）；否则超期剔除。 */
function releaseWithin(detail, days) {
  if (!(days > 0)) return { ok: true };              // 未启用该规则
  const d = detail || {};
  const rel = String(d.release || '');
  const yrs = String(d.years || '');
  // 优先从 release 提取完整年月日：2026-11-20 / 2026/11/20 / 2026年11月20日
  let y = 0, mo = 0, day = 0;
  let m = rel.match(/\b(19[6-9]\d|20[0-4]\d)\s*[-/.年]\s*(\d{1,2})\s*[-/.月]\s*(\d{1,2})/);
  if (m) { y = +m[1]; mo = +m[2]; day = +m[3]; }
  else {
    // 退而求其次：release 里只有年份，或 years 字段
    m = rel.match(/\b(19[6-9]\d|20[0-4]\d)\b/) || yrs.match(/\b(19[6-9]\d|20[0-4]\d)\b/);
    if (m) { y = +m[1]; mo = 6; day = 15; }          // 仅年份时取年中，避免边界误判
  }
  // 【严格】无法确认上映日期 → 不离线（用户规则：上映日期不对的就不要离线）
  if (!y) return { ok: false, unknown: true, reason: '无上映日期信息' };
  // 上映日期时间戳（本地）
  let releaseTs;
  try { releaseTs = new Date(y, Math.max(0, mo - 1), day || 1).getTime(); }
  catch (e) { return { ok: false, unknown: true, reason: '上映日期解析失败' }; }
  const ageDays = (Date.now() - releaseTs) / 86400000;
  // 未来日期（>今天+7天）视为异常 → 不离线；仅容忍 7 天内的小误差（时区/预售标错）
  if (ageDays < -7) return { ok: false, date: y + '-' + mo + '-' + day, year: y, reason: '上映日期在未来' };
  return { ok: ageDays <= days, date: y + '-' + mo + '-' + day, year: y, ageDays: Math.floor(ageDays) };
}

/* 集号分组键：同一集的多个版本归为一组比较体积。
 * 修复（2026-12-21）：原实现只认 SxxExx / 第N集，动漫常见的「第N话」「第N-M集区间」「全N集」
 * 以及「第N季 第N集」的季号、以及「第01集」与「S01E01」混用，都会漏集/重复提交。 */
function _cnNum(s) {
  const t = String(s || '').trim();
  if (/^\d+$/.test(t)) return parseInt(t, 10);
  const map = { '一': 1, '二': 2, '两': 2, '三': 3, '四': 4, '五': 5, '六': 6, '七': 7, '八': 8, '九': 9 };
  if (t === '十') return 10;
  const m = /^([一二三四五六七八九])?十([一二三四五六七八九])?$/.exec(t);
  if (m) return (m[1] ? map[m[1]] : 1) * 10 + (m[2] ? map[m[2]] : 0);
  return map[t] || 0;
}
function _seasonOf(nm) {
  let m = /第\s*([0-9一二三四五六七八九十两]+)\s*季/.exec(nm);
  if (m) { const n = _cnNum(m[1]); if (n) return n; }
  m = /(?:^|[^A-Za-z0-9])S(\d{1,2})(?:[^A-Za-z0-9]|$)/.exec(nm);
  if (m) { const n = parseInt(m[1], 10); if (n) return n; }
  return 1;
}
function parseEpKey(s) {
  const nm = String((s && (s.zname || s.name)) || '');
  const season = _seasonOf(nm);
  let m = /S(\d{1,2})\s*E(\d{1,3})/i.exec(nm);
  if (m) {
    const sN = parseInt(m[1], 10), eN = parseInt(m[2], 10);
    return { key: 'S' + sN + 'E' + eN, kind: 'single', season: sN, from: eN, to: eN, order: eN, seasonOrder: sN };
  }
  // 区间包：第13-18集 / 第13~18话 / 第13至18集
  m = /第\s*(\d{1,4})\s*[-~–—到至]\s*(\d{1,4})\s*[集话話期回]/.exec(nm);
  if (m) {
    const a = parseInt(m[1], 10), b = parseInt(m[2], 10);
    const lo = Math.min(a, b), hi = Math.max(a, b);
    return { key: 'S' + season + 'R' + lo + '-' + hi, kind: 'range', season: season, from: lo, to: hi, order: hi, seasonOrder: season };
  }
  // 离散列表包：第15,18集 / 第15、18话
  m = /第\s*(\d{1,4}(?:\s*[,，、]\s*\d{1,4})+)\s*[集话話期回]/.exec(nm);
  if (m) {
    const nums = (m[1].match(/\d{1,4}/g) || []).map(Number).filter(function (n) { return n > 0; });
    if (nums.length) {
      const lo = Math.min.apply(null, nums), hi = Math.max.apply(null, nums);
      return { key: 'S' + season + 'E' + nums.slice().sort(function (a, b) { return a - b; }).join('+'), kind: 'range', season: season, from: lo, to: hi, order: hi, seasonOrder: season };
    }
  }
  // 全集 / 全N集（含第N季）
  m = /全\s*(\d{1,4})\s*[集话話期回]/.exec(nm);
  if (m || /全集/.test(nm)) {
    const tot = m ? parseInt(m[1], 10) : 0;
    return { key: 'S' + season + 'ALL', kind: 'full', season: season, from: 1, to: tot, order: 0, seasonOrder: season };
  }
  // 单集：第6集 / 第01话 / 第3期 / 第4回
  m = /第\s*(\d{1,4})\s*[集话話期回]/.exec(nm);
  if (m) {
    const n = parseInt(m[1], 10);
    return { key: 'S' + season + 'E' + n, kind: 'single', season: season, from: n, to: n, order: n, seasonOrder: season };
  }
  // E01 / EP01
  m = /(?:^|[^A-Za-z0-9])E(?:P)?\s*(\d{1,3})(?:[^0-9]|$)/i.exec(nm);
  if (m) {
    const n = parseInt(m[1], 10);
    return { key: 'S' + season + 'E' + n, kind: 'single', season: season, from: n, to: n, order: n, seasonOrder: season };
  }
  return { key: '_', kind: 'movie', season: season, from: 0, to: 0, order: 0, seasonOrder: season };
}
function epKey(s) { return parseEpKey(s).key; }
/* 一个种子/分组能覆盖哪些集（用于合集与单集/区间之间去重，避免同一集被下两遍） */
function _coverageOf(info) {
  const out = new Set();
  if (!info) return out;
  if (info.kind === 'single') out.add('S' + info.season + 'E' + info.from);
  else if (info.kind === 'range' || info.kind === 'full') {
    if (info.from > 0 && info.to >= info.from && (info.to - info.from) <= 3000) {
      for (let e = info.from; e <= info.to; e++) out.add('S' + info.season + 'E' + e);
    }
  }
  return out;
}

/* 站点“已覆盖到的最新集”：遍历所有种子，取单集/区间/全集的最大终值（季号×10万+集号） */
function siteMaxCovered(seeds) {
  let best = -1;
  (seeds || []).forEach(function (s) {
    const inf = parseEpKey(s);
    let end = 0;
    if (inf.kind === 'single') end = inf.order;
    else if (inf.kind === 'range' || inf.kind === 'full') end = inf.to > 0 ? inf.to : 0;
    if (end > 0) {
      const v = (inf.seasonOrder || 1) * 100000 + end;
      if (v > best) best = v;
    }
  });
  return best;
}

/* doneCov 里该作品已下过的最大集号（季号×10万+集号） */
function doneCovMaxEp(code) {
  const d = cfg.doneCov && cfg.doneCov[String(code)];
  if (!d) return -1;
  let best = -1;
  (d.ranges || []).forEach(function (r) {
    const v = (Number(r[0]) || 1) * 100000 + Number(r[2] || 0);
    if (v > best) best = v;
  });
  (d.all || []).forEach(function (s) {
    const v = (Number(s) || 1) * 100000 + 5000;
    if (v > best) best = v;
  });
  return best;
}

/* 官方更新判定（用户规则 2026-12-21）：
 * L1 优先 TMDB：有“下一集”/在制作/最近播出在窗口内 → 认定官方在更新。
 * L1 不成立（TMDB 滞后、无数据、已完结）时，用两层站点可信度检验，两者都通过才放行：
 *   L2 当天存在 new=1 且 ezt=day 的种子（站点自标“新资源”）
 *   L3 集号增长：站点已覆盖的最新集 > doneCov 已下过的最新集（说明确实多了新内容）
 * 返回 { ok, level, why }；level: 'tmdb' | 'site' | 'none' */
async function officialUpdateGate(d, title, code, day) {
  const airDays = Math.max(1, Number(cfg.monitor && cfg.monitor.animeAirDays) || 30);
  let st = null;
  try { st = await LTMDB.tvStatus(title); } catch (e) { st = null; }
  if (st) {
    const nextTs = st.nextAirDate ? Date.parse(String(st.nextAirDate).slice(0, 10) + 'T00:00:00Z') : NaN;
    const lastTs = st.lastAirDate ? Date.parse(String(st.lastAirDate).slice(0, 10) + 'T00:00:00Z') : NaN;
    const nextSoon = isFinite(nextTs) && nextTs >= Date.now() - 8 * 86400000 && nextTs <= Date.now() + 30 * 86400000;
    const lastRecent = isFinite(lastTs) && (Date.now() - lastTs) <= airDays * 86400000 && (Date.now() - lastTs) >= -8 * 86400000;
    const inProd = st.inProduction === true || /Returning|Production|Planned|Pilot/i.test(String(st.status || ''));
    /* 官方排期命中“今天”最硬 */
    const nextIsDay = st.nextAirDate && String(st.nextAirDate).slice(0, 10) === day;
    const lastIsDay = st.lastAirDate && String(st.lastAirDate).slice(0, 10) === day;
    if (nextIsDay || lastIsDay) return { ok: true, level: 'tmdb', why: 'TMDB 官方排期命中 ' + day };
    if (nextSoon || lastRecent || inProd) {
      return { ok: true, level: 'tmdb', why: 'TMDB 在播（' + [st.status, st.nextAirDate ? '下一集 ' + st.nextAirDate : '', st.lastAirDate ? '最近 ' + st.lastAirDate : ''].filter(Boolean).join('，') + '）' };
    }
  }
  /* L2 + L3 站点两层检验 */
  const all = d.all_seeds || [];
  const todayNew = all.filter(function (s) { return seedDayOf(s) === day && Number(s.new) === 1; });
  const l2 = todayNew.length > 0;
  const siteMax = siteMaxCovered(all);
  const doneMax = doneCovMaxEp(code);
  const l3 = siteMax > doneMax && siteMax > 0;
  if (l2 && l3) {
    /* 用户规则 2026-12-21：走 L2/L3 站点兜底时，同样要过 180 天上映（当前季首播）限制，
     * 避免“TMDB 滞后 + 老片重传”被站点两层误放行。L1（TMDB 明确在播）不受此限。 */
    const cDays = Number(cfg.monitor && cfg.monitor.contentReleaseDays) || 0;
    if (cDays > 0) {
      const rr = releaseWithin(d, cDays);
      if (!rr.ok) {
        const rd = (rr && (rr.date || rr.year)) || '';
        return { ok: false, level: 'none', why: '站点两层通过但上映超 ' + cDays + ' 天（' + (rd || rr.reason || '无日期') + '）' };
      }
    }
    return { ok: true, level: 'site', why: 'TMDB滞后/无数据，站点两层通过（当天 new=1 共 ' + todayNew.length + ' 个；站点最新集号 ' + siteMax + ' > 已下 ' + (doneMax < 0 ? '无' : doneMax) + '）' };
  }
  const why = !l2 && !l3 ? '当天无 new=1 新资源、集号也无增长'
    : (!l2 ? '当天没有 new=1 新资源' : ('集号无增长（站点最新 ' + siteMax + ' ≤ 已下 ' + doneMax + '）'));
  return { ok: false, level: 'none', why: why };
}

/* 电影 TMDB 校验（用户规则 2026-12-22：所有类型都必须过 TMDB 校验，通过才可以离线）。
 * 必要条件：TMDB 查得到该电影，且有明确上映日期、状态已上映、上映日期在 contentReleaseDays 内。
 * 查不到 / 日期不明 / 未上映 / 超窗口 → 一律不通过（不放行）。 */
async function movieOfficialGate(d, title, day) {
  const yearHint = String((d && (d.years || d.year)) || '').match(/\d{4}/);
  let st = null;
  try { st = await LTMDB.movieStatus(title, yearHint ? yearHint[0] : ''); } catch (e) { st = null; }
  if (!st) return { ok: false, level: 'none', why: 'TMDB 查无此电影' };
  const rd = String(st.releaseDate || '').slice(0, 10);
  if (!/^\d{4}-\d{2}-\d{2}$/.test(rd)) return { ok: false, level: 'none', why: 'TMDB 无明确上映日期' };
  const ts = Date.parse(rd + 'T00:00:00Z');
  if (!isFinite(ts)) return { ok: false, level: 'none', why: 'TMDB 上映日期无效' };
  const age = Math.floor((Date.now() - ts) / 86400000);
  const cDays = Number(cfg.monitor && cfg.monitor.contentReleaseDays) || 0;
  if (cDays > 0 && (age > cDays || age < -7)) {
    return { ok: false, level: 'none', why: 'TMDB 上映 ' + rd + '（' + age + '天前）超 ' + cDays + ' 天' };
  }
  const s = String(st.status || '').trim();
  if (s && !/^Released$|^已上映$/i.test(s)) return { ok: false, level: 'none', why: 'TMDB 状态 ' + s + '（未上映）' };
  return { ok: true, level: 'tmdb', why: 'TMDB 电影已上映 ' + rd + '（' + age + '天前）' + (s ? '，状态 ' + s : '') };
}

/* “当天更新”判定：本地日期字符串 YYYY-MM-DD。
 * 种子级时间：详情 all_seeds[].ezt（日期字符串）优先，published_at（秒时间戳）兜底。 */
function ymdLocal(tsMs) {
  const d = new Date(Number(tsMs) || Date.now());
  return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0');
}
function dayOfEzt(ezt) {
  const n = Number(ezt) || 0;
  if (!n) return '';
  return ymdLocal(n > 1e12 ? n : n * 1000);
}
function seedDayOf(s) {
  if (!s) return '';
  const e = String(s.ezt || '').trim();
  const m = /^(\d{4}-\d{2}-\d{2})/.exec(e);
  if (m) return m[1];
  const p = Number(s.published_at) || 0;
  if (p > 0) return ymdLocal(p > 1e12 ? p : p * 1000);
  return '';
}

/* 处理一部新片：取详情 → 挑种子 → 拿磁力 → 提交 115
 * opts.ezt：列表资源行上线时间（秒），用于“最近 releaseDays 天上线”的窗口判定
 * opts.day：只离线哪一天更新的磁力链接（YYYY-MM-DD，默认今天） */
async function processItem(code, title, opts) {
  const dj = await siteApiGated('/prod/api/v1/getVideoDetail?id=' + encodeURIComponent(code));
  if (!dj || dj.code !== 200 || !dj.data) throw new Error((dj && dj.message) || '详情获取失败');
  if (dj.data.need_view_verify) throw new Error('站点要求观看验证（过码未成），稍后重试');
  const onlyToday = cfg.monitor.onlyTodayUpdates !== false;
  const day = String((opts && opts.day) || ymdLocal(Date.now()));
  /* 磁力离线时间窗口（用户规则 2026-12-21 定稿）：统一按「最近上线/更新」判定，
   * 不再区分电影/动漫，也不再用上映日期。
   * 优先：列表资源行上线时间 ezt（秒）> 详情 seed_updated_at/updated_at/created_at；
   * 无法确定上线时间 → 不离线（严格）。 */
  const releaseDays = Number(cfg.monitor && cfg.monitor.releaseDays) || 0;
  const animeFiles = (dj.data.all_seeds || []).map(function (s) { return { name: s.zname || s.name || '' }; });
  const animeMovie = isAnimeMovie(title, animeFiles);
  const typeNum = Number(dj.data.type) || 0;
  const animeByClass = /动画|動畫|动漫|動漫|アニメ/.test(String(dj.data.class || ''));
  const isMovie = typeNum === 1 || animeMovie;                       // 电影（含动漫剧场版）
  const isAnime = (isAnimeShare(title, animeFiles) || animeByClass) && !isMovie;   // 动漫剧集（正在更新的番）
  const isTvSeries = !isMovie && !isAnime;                           // 非动漫电视剧/综艺
  /* 用户规则 2026-12-21：日本动漫以后不再离线（只跳过日本产动漫，日本真人剧不受影响）。 */
  const animeContent = isAnimeShare(title, animeFiles) || animeByClass || animeMovie;
  const jpAnime = animeContent && (/日本/.test(String(dj.data.production_area || '')) || /日语|日本語/.test(String(dj.data.language || '')) || /日本/.test(String(dj.data.release || '')));
  if (cfg.monitor.skipJapaneseAnime !== false && jpAnime) {
    log('info', '日本动漫不离线（跳过）：' + (dj.data.production_area || '') + (dj.data.language ? ' / ' + dj.data.language : ''), title);
    notify('release_skip', { title: title, reason: '日本动漫不离线', area: dj.data.production_area || '', language: dj.data.language || '' });
    cfg.seen[code] = Date.now(); pruneSeen();
    return 0;
  }
  if (releaseDays > 0) {
    let rejected = false, reason = '', rDate = '', rAge = null;
    let ts = 0, srcName = '';
    const ezt = Number(opts && opts.ezt) || 0;
    if (ezt > 0) {
      ts = ezt > 1e12 ? ezt : ezt * 1000;   // 兼容秒/毫秒
      srcName = '资源上线';
    } else {
      const upd = String(dj.data.seed_updated_at || dj.data.updated_at || dj.data.created_at || '');
      const um = upd.match(/(\d{4})-(\d{2})-(\d{2})/);
      if (um) { ts = new Date(+um[1], +um[2] - 1, +um[3]).getTime(); srcName = '种子更新'; }
    }
    if (!ts) {
      rejected = true; reason = '无上线/更新时间，无法确认最近上线';
    } else {
      rDate = new Date(ts).toISOString().slice(0, 10);
      rAge = Math.floor((Date.now() - ts) / 86400000);
      if (rAge > releaseDays) { rejected = true; reason = srcName + ' ' + rDate + '（' + rAge + '天前，超' + releaseDays + '天）'; }
      else if (rAge < -7) { rejected = true; reason = srcName + '时间在未来（' + rDate + '）'; }
    }
    if (rejected) {
      log('info', (isAnime ? '动漫' : '') + reason + ' 超出 ' + releaseDays + ' 天窗口，不离线', title);
      notify('release_skip', { title: title, reason: reason, date: rDate, ageDays: rAge, window: releaseDays, anime: isAnime });
      cfg.seen[code] = Date.now(); pruneSeen();   // 记为已处理，避免每轮重复判断
      return 0;
    }
  }
  /* 电影（含动漫剧场版）和电视剧/综艺：上映日期必须在最近 contentReleaseDays（默认 180）天内；
   * 电视剧之后还会再过一层 TMDB 连载校验；动漫剧集走 TMDB 连载校验（不套 180 天上映限制）。
   * 无法确定上映日期 → 不离线（严格）。 */
  const contentReleaseDays = Number(cfg.monitor && cfg.monitor.contentReleaseDays) || 0;
  if (contentReleaseDays > 0 && (isMovie || isTvSeries)) {
    let relDetail = dj.data;
    if (isTvSeries) {
      /* 按“当前季首播”：站点 release 有完整日期就用它（详情本来就是当前季）；
       * 只有年份/缺失时，回退 TMDB 对应季的 air_date。 */
      const relStr = String(dj.data.release || '');
      const hasFullDate = /\b(19[6-9]\d|20[0-4]\d)\s*[-/.年]\s*(\d{1,2})\s*[-/.月]\s*(\d{1,2})/.test(relStr);
      if (!hasFullDate) {
        let st = null;
        try { st = await LTMDB.tvStatus(title); } catch (e) { st = null; }
        const curSeason = (((dj.data.seasons || []).find(function (x) { return x && x.current; })) || {}).season;
        const sNo = Number(dj.data.season_no) || Number(curSeason) || 1;
        const ss = st && st.seasons && st.seasons.find(function (x) { return Number(x.seasonNumber) === Number(sNo); });
        if (ss && ss.airDate) {
          relDetail = Object.assign({}, dj.data, { release: ss.airDate });
          log('info', '当前季(第' + sNo + '季)首播按 TMDB：' + ss.airDate, title);
        }
      }
    }
    const rr = releaseWithin(relDetail, contentReleaseDays);
    if (!rr.ok) {
      const rdate = (rr && (rr.date || rr.year)) || '';
      const reason = rr.reason
        ? (rr.reason + (rdate ? '（' + rdate + '）' : ''))
        : ('上映 ' + (rdate || '?') + '（' + (rr.ageDays != null ? rr.ageDays : '?') + '天前，超' + contentReleaseDays + '天）');
      log('info', reason + '，不离线', title);
      notify('release_skip', { title: title, reason: reason, date: rdate, ageDays: rr.ageDays, window: contentReleaseDays });
      cfg.seen[code] = Date.now(); pruneSeen();
      return 0;
    }
  }
  /* 方案 3：电影如果在网盘里已经有一份（片级精确命中），直接跳过，不再消耗磁力配额。 */
  if (isMovie && cfg.monitor.blockMovieIfInStock !== false && filmExactInStock(title)) {
    log('info', '整部电影已在网盘（片级存量命中），跳过离线以省磁力配额', title);
    cfg.seen[code] = Date.now(); pruneSeen();
    return 0;
  }
  /* 官方更新校验（用户规则 2026-12-22：所有类型都必须经过 TMDB 校验，这是必要条件，通过才可以离线）：
   * 电影 → movieOfficialGate（TMDB 有纪录 + 已上映 + 上映≤180 天）；
   * 动漫/电视剧 → officialUpdateGate（TMDB 优先，TMDB 滞后时站点两层 + 180 天兜底）。
   * 不再有“在 180 天内免校验”的豁免。 */
  let tmdbApproved = false;   // TMDB 已通过 → 不再要求 new=1
  if (isMovie) {
    const mg = await movieOfficialGate(dj.data, title, day);
    if (!mg.ok) {
      const reason = '电影 TMDB 校验未通过（' + mg.why + '），不离线';
      log('info', reason, title);
      notify('release_skip', { title: title, reason: reason, window: contentReleaseDays });
      cfg.seen[code] = Date.now(); pruneSeen();
      return 0;
    }
    log('info', '电影 TMDB 校验通过：' + mg.why, title);
    tmdbApproved = true;
  } else {
    const gate = await officialUpdateGate(dj.data, title, code, day);
    if (!gate.ok) {
      const reason = '官方更新校验未通过（' + gate.why + '），不离线';
      log('info', reason, title);
      notify('release_skip', { title: title, reason: reason, window: contentReleaseDays });
      cfg.seen[code] = Date.now(); pruneSeen();
      return 0;
    }
    log('info', '官方更新校验通过［' + gate.level + '］：' + gate.why, title);
    if (gate.level === 'tmdb') tmdbApproved = true;
  }
  const rawSeeds = dj.data.all_seeds || [];
  /* 动漫：先算出“整体最新一集”的集号 key（用于只取最新一集，不受当天/过滤影响） */
  let animeLatestKey = '';
  if (isAnime) {
    let bestOrd = -1;
    rawSeeds.forEach(function (s) {
      const inf = parseEpKey(s);
      if (inf.kind === 'single') {
        const ord = inf.seasonOrder * 100000 + inf.order;
        if (ord > bestOrd) { bestOrd = ord; animeLatestKey = inf.key; }
      }
    });
  }
  let seeds = rawSeeds;
  /* 【用户规则 2026-12-21】只离线“当天更新”的磁力链接（对电影/电视剧/动漫全部生效）：
   * 只保留种子自身 ezt / published_at 为当天（day）的链接；不补旧集、不补老种子。 */
  if (onlyToday) {
    const beforeDay = seeds.length;
    seeds = seeds.filter(function (s) { return seedDayOf(s) === day; });
    if (beforeDay !== seeds.length) log('info', '只保留 ' + day + ' 当天更新的磁力链接（' + seeds.length + '/' + beforeDay + '）', title);
    if (!seeds.length) { log('info', '没有 ' + day + ' 当天更新的磁力链接，跳过', title); return 0; }
  }
  /* 用户规则 2026-12-21：`new=1` 升为硬条件——只从站点自标的“新资源”里选种子（电影/电视剧/动漫全部适用）。
   * 这样可过滤掉“当天重传/补种但不是官方新发布”的老种子。 */
  if (cfg.monitor.requireNewFlag === true && !tmdbApproved) {   // 默认关闭：new=1 是站点“最新5条”标签，不可靠；仅 L2 兜底才强制
    const beforeNew = seeds.length;
    seeds = seeds.filter(function (s) { return Number(s.new) === 1; });
    if (beforeNew !== seeds.length) log('info', '只保留 new=1 新资源种子（' + seeds.length + '/' + beforeNew + '）', title);
    if (!seeds.length) { log('info', '当天没有 new=1 的新资源种子，跳过', title); return 0; }
  }
  // 用户规则：种子先剔 ISO 原盘 + .ts 视频流（不进入离线候选）
  seeds = seeds.filter(function (s) { return !isIsoSeed(s) && !isTsSeed(s); });
  /* 用户规则 2026-12-22：小于 500MB 的种子也不要离线（多半是片花/残档/低质）。
   * 体积未知（sizeOf 解析不出）→ 放行，不误杀。 */
  const minSeedMB = Number(cfg.monitor && cfg.monitor.minSeedMB != null ? cfg.monitor.minSeedMB : 500) || 0;
  if (minSeedMB > 0) {
    const beforeSize = seeds.length;
    seeds = seeds.filter(function (s) {
      const mb = seedSizeMB(s);
      return mb <= 0 || mb >= minSeedMB;
    });
    if (beforeSize !== seeds.length) log('info', '剔除小于 ' + minSeedMB + 'MB 的种子（' + seeds.length + '/' + beforeSize + '）', title);
    if (!seeds.length) { log('info', '当天种子都小于 ' + minSeedMB + 'MB，跳过', title); return 0; }
  }
  // 失败片黑名单：累计失败多次的片/集，7天内不再提交（省额度）
  const blBefore = seeds.length;
  seeds = seeds.filter(function (s) { return !isBlacklisted(s.zname || s.name || ''); });
  if (blBefore > seeds.length) log('info', '失败片黑名单跳过 ' + (blBefore - seeds.length) + ' 个种子', title);
  if (!seeds.length) { log('info', '没有可转存的种子（ISO/ts/失败黑名单已剔除）', title); return 0; }

  /* 存量去重（对比目录树）：已有的片/集数不重复离线。
   * 用种子名生成指纹（片名|年份|SxxExx / MOVIE），命中目录树指纹库则跳过。
   * 无法确定指纹的种子放行（避免误杀新集）。 */
  const stock = loadStock();
  seeds = seeds.filter(function (s) {
    const nm = String(s.zname || s.name || '');
    /* 方案 2：先查网盘实时目录，再查存量指纹库（两者命中都直接跳过，省磁力配额） */
    if (diskIndexHit(nm)) { log('info', '网盘目录已有，跳过离线：' + nm.slice(0, 50), title); return false; }
    if (!stock || !stock.size) return true;
    if (stockFingerprintHit(nm, stock)) { log('info', '存量已有，跳过离线：' + nm.slice(0, 50), title); return false; }
    return true;
  });
  if (!seeds.length) { log('info', '所有种子均已在存量目录树中，跳过', title); return 0; }

  /* 类型化候选（2026-12-21 用户目标）：
   * - 电影：当天更新的各版本保留，分组后只取 1 个最好的版本
   * - 电视剧/综艺：只取单集种子（当天更新的新集都下，每集 1 个最好版本）；合集/区间包不参与
   * - 动漫：只取“整体最新一集”的单集种子，且必须是当天更新的；其它集/包不参与 */
  if (isAnime) {
    if (!animeLatestKey) { log('info', '没有任何单集种子，无法确定最新一集，跳过', title); return 0; }
    seeds = seeds.filter(function (s) { const inf = parseEpKey(s); return inf.kind === 'single' && inf.key === animeLatestKey; });
    if (!seeds.length) { log('info', '最新一集 ' + animeLatestKey + ' 在 ' + day + ' 没有单集磁力，跳过', title); return 0; }
    log('info', '动漫只取最新一集 ' + animeLatestKey, title);
  } else if (isTvSeries) {
    seeds = seeds.filter(function (s) { return parseEpKey(s).kind === 'single'; });
    if (!seeds.length) { log('info', day + ' 当天没有单集磁力（只有合集/区间包），跳过', title); return 0; }
  }

  /* 组装提交清单：all 模式全部提交；first 模式按集分组各挑最优，
   * 组内其余版本（体积降序）作为离线失败/超时后的自动换源备选。
   * 修复（2026-12-21）：优先「单集」，次选「区间/离散包」，再次「全集」，避免同一批集被单集与合集各下一遍；
   * 无集号的电影/未知命名照常按组挑最优。 */
  const pairs = [];
  if (cfg.monitor.seeds === 'all') {
    seeds.forEach(function (s) { pairs.push({ seed: s, grp: null, ep: '_' }); });
  } else {
    const groups = {};
    seeds.forEach(function (s) {
      const info = parseEpKey(s);
      const g = (groups[info.key] = groups[info.key] || { info: info, seeds: [] });
      g.seeds.push(s);
    });
    const byKind = { single: [], range: [], full: [], movie: [] };
    Object.keys(groups).forEach(function (k) { byKind[groups[k].info.kind].push(k); });
    /* 覆盖优先：先「全集」（一包全季，最省任务数），再用「区间/离散包」补未覆盖的集，最后用「单集」补缺。
     * 已经覆盖过的集不再重复提交（修复同一集被单集+合集下两遍、以及合集互相覆盖的漏洞）。 */
    const use = [], covered = new Set();
    /* 该作品此前已经提交过的集（作品更新后重新处理时只补没下过的集） */
    const done = cfg.doneCov && cfg.doneCov[code];
    const doneKeys = new Set((done && done.keys) || []);
    if (done) {
      (done.all || []).forEach(function (s) { for (let e = 1; e <= 5000; e++) covered.add('S' + s + 'E' + e); });
      (done.ranges || []).forEach(function (r) {
        const hi = Math.min(r[2], r[1] + 5000);
        for (let e = r[1]; e <= hi; e++) covered.add('S' + r[0] + 'E' + e);
      });
    }
    function addGroup(k) {
      if (doneKeys.has(k)) return;
      if (use.indexOf(k) >= 0) return;
      use.push(k);
      _coverageOf(groups[k].info).forEach(function (e) { covered.add(e); });
    }
    function addIfCoversNew(k) {
      const cov = _coverageOf(groups[k].info);
      if (!cov.size) { if (!use.length) addGroup(k); return; }   // 覆盖范围未知（如没有“全N集”字样）：兜底只在没有别的组时用
      let adds = false;
      cov.forEach(function (e) { if (!covered.has(e)) adds = true; });
      if (adds) addGroup(k);
    }
    byKind.full.forEach(addIfCoversNew);
    byKind.range.slice().sort(function (a, b) { return ((groups[b].info.to) || 0) - ((groups[a].info.to) || 0); }).forEach(addIfCoversNew);
    byKind.single.forEach(addIfCoversNew);
    if (!use.length) byKind.movie.forEach(addGroup);
    const dropped = Object.keys(groups).length - use.length;
    if (dropped > 0) log('info', '分组去重：采用 ' + use.length + ' 组（全集→区间→单集覆盖补缺），跳过 ' + dropped + ' 个已被覆盖的组', title);
    use.forEach(function (k) {
      const g = groups[k];
      const best = pickBest(g.seeds);
      if (best) pairs.push({ seed: best, grp: g.seeds, ep: k, info: g.info });
    });
    // 最新的季/集优先（配合每轮每部提交上限）
    pairs.sort(function (a, b) {
      const ia = a.info || {}, ib = b.info || {};
      return (ib.seasonOrder - ia.seasonOrder) || (ib.order - ia.order);
    });
  }
  // 上映/更新时间窗口已在 processItem 里按类型（动漫/非动漫）判定，这里不再重复过滤。

  const cap = Math.max(1, Number(cfg.monitor.maxEpisodesPerTitle) || 3);   // 每部每轮最多提交几个任务（防单部剧吃光月度额度）
  let n = 0, stopAt = pairs.length, brokeQuota = false;
  for (let pi = 0; pi < pairs.length; pi++) {
    const p = pairs[pi];
    if (n >= cap) { stopAt = pi; break; }
    // 月度额度保护：额度用尽则停止本轮后续提交（避免超额扣次）
    if (!quotaOK(title)) { brokeQuota = true; stopAt = pi; break; }
    if (quotaLeft !== null && quotaLeft <= 0) { brokeQuota = true; stopAt = pi; break; }
    const s = p.seed;
    const mj = await siteApiGated('/prod/api/v1/recordMagnetView?id=' + encodeURIComponent(s.id) + '&grant=');
    const link = mj && mj.data && (mj.data.zlink || mj.data.link);
    if (!link) throw new Error((mj && mj.message) || '磁力获取失败');
    if (!/^magnet:/i.test(link)) { log('info', '返回的不是磁力链接，跳过', title); continue; }
    const full = withDn(link, s.zname || title);
    const h = hashOf(full);
    if (h && cfg.hashes[h]) { doneCovMark(code, p.info, p.ep); continue; }               // 同 hash 已转过存
    /* 提交前最后一查：网盘目录里已有同名文件 → 跳过，不消耗磁力配额 */
    if (diskIndexHit(s.zname || title)) { log('info', '提交前复查：网盘目录已有，跳过', title + ' · ' + (s.zname || '')); doneCovMark(code, p.info, p.ep); continue; }
    try {
      await addTask(full, cfg.pid);
    } catch (e) {
      // 115 对重复任务会拒绝：视为已转过存，记 hash 不再重试
      if (/重复|已存在|exist/i.test(e.message)) {
        if (h) { cfg.hashes[h] = Date.now(); pruneHashes(); }
        doneCovMark(code, p.info, p.ep);
        try { addToLocalStock(title, [{ name: s.zname || title }], true); } catch (e) {}
        log('info', '任务已在 115 中存在，跳过', title + ' · ' + (s.zname || ''));
        continue;
      }
      // 单个磁力链接本身被 115 拒绝（“错误的链接”等）：跳过该种子，继续本片其余集，不整片失败重试
      if (/错误的链接|链接错误|无效.*链接|磁力.*(无效|失效|错误)/i.test(e.message)) {
        log('err', '磁力链接被 115 拒绝，跳过该种子：' + e.message, title + ' · ' + (s.zname || ''));
        try { recordFail(s.zname || ''); } catch (_) {}
        continue;
      }
      throw e;
    }
    if (h) { cfg.hashes[h] = Date.now(); pruneHashes(); }
    doneCovMark(code, p.info, p.ep);
    /* 离线提交成功即登记本地增量存量（用户要求）：不等 watch 完成，避免观察表被裁剪后漏登记。
     * 若后续离线最终失败，requeueFailedEpisode 会撤销这些指纹，允许重试。 */
    try { addToLocalStock(title, [{ name: s.zname || title }], true); } catch (e) {}
    quotaInc();   // 月度额度累计（成功提交一次离线）
    if (quotaLeft !== null) quotaLeft = Math.max(0, quotaLeft - 1);
    /* 登记降级观察：所有提交都登记（即使这一集只有一个版本），失败时能自动重试/清覆盖，不再永久漏集；
     * 同集还有其它版本时由 watchTick 自动换源。 */
    if (p.info || (p.grp && p.grp.length > 1)) watchAdd(code, title, p.ep, h, s.zname, p.info, day);
    notify('magnet', { title: title, name: s.zname, folder: cfg.folder, link: link });
    n++;
    log('add', '已提交 115 离线（' + cfg.folder + (p.grp && p.grp.length > 1 ? '，同集另有 ' + (p.grp.length - 1) + ' 个备选可自动换源' : '') + '）', title + ' · ' + (s.zname || ''));
  }
  if (stopAt < pairs.length) {
    const prev = cfg.pendingTitles[code];
    cfg.pendingTitles[code] = { title: title, at: Date.now(), tries: prev ? (prev.tries || 0) : 0, day: day };
    prunePending();
    log('info', brokeQuota
      ? ('本月额度已用尽，剩 ' + (pairs.length - stopAt) + ' 个排队，等下月恢复后继续')
      : ('本片每轮最多提交 ' + cap + ' 个，剩 ' + (pairs.length - stopAt) + ' 个排队下轮继续'), title);
  } else if (!brokeQuota) {
    delete cfg.pendingTitles[code];
  }
  return n;
}

/* ---------------- 待归档清理：删非视频 + 自动重命名视频 ----------------
 * 磁力离线会把种子里所有文件都下载（ass/srt/docx/txt 等），115 提交时无法只选视频，
 * 所以落地后定期扫描「待归档」：
 *   1) 非视频文件（不在 VIDEO_EXT 白名单）→ 删除
 *   2) 视频文件 → 提取关键信息规范化命名（片名.年份.SxxExx.mkv），供 symedia 刮削
 * 只处理 115 网盘文件，本地零风险；改名用 normalize（已是规范名的会被跳过，不重复改）。
 * cfg.cleanup = { doneFids: {fid:time}, lastRun } —— 记录已处理的 fid，避免重复删/改。 */
/* 递归收集目录下所有文件（含子文件夹） */
async function collectFilesRecursive(pid, depth, out) {
  depth = depth || 0;
  out = out || [];
  if (depth > 4) return out;   // 防无限递归，最多 4 层
  try {
    const files = await listTargetFiles(pid);
    files.forEach(function (f) { out.push(f); });
    const dirs = await dirList(pid);
    for (const d of dirs) {
      await collectFilesRecursive(d.id, depth + 1, out);
      await sleep(150);
    }
  } catch (e) {}
  return out;
}

async function cleanupArchive(manual) {
  if (!cfg.cookie) return { skipped: 'no_cookie' };
  cfg.cleanup = cfg.cleanup || {};
  cfg.cleanup.doneFids = cfg.cleanup.doneFids || {};
  /* 按目录分流（用户要求 2026-12-19）：
   *  - 资源库转存（sharePid）：按规则提取片名/年份/集数改名（不删文件）→ RENAME_ON_SHARE=true
   *  - 待归档（pid）：不改名、不删非视频（磁力离线目录原样保留）
   * 两边都没动作时直接跳过，省 115 接口调用、降低风控风险。 */
  const targets = [];
  if (cfg.sharePid && RENAME_ON_SHARE && String(cfg.sharePid) !== String(cfg.pid)) targets.push({ pid: cfg.sharePid, rename: true, del: false, label: '资源库转存' });
  /* 待归档是硬规则不改名目录：即使将来打开清理/改名开关，也不把它加入目标 */
  if (cfg.pid && (DELETE_NON_VIDEO || RENAME_ON_ARCHIVE) && !isArchiveTarget(cfg.pid)) targets.push({ pid: cfg.pid, rename: RENAME_ON_ARCHIVE, del: DELETE_NON_VIDEO, label: '待归档' });
  const out = { scanned: 0, deleted: 0, renamed: 0, errs: [] };
  if (!targets.length) return { skipped: 'disabled' };
  try {
    for (const t of targets) {
      /* 兜底：目标若就是待归档，跳过改名/删除，只允许只读扫描 */
      if (isArchiveTarget(t.pid)) { t.rename = false; t.del = false; }
      const files = await collectFilesRecursive(t.pid, 0, []);
      out.scanned += files.length;
      if (t.del) {
        const delFids = [];
        for (const f of files) {
          if (!/\.(mkv|mp4)$/i.test(String(f.n || ''))) delFids.push(f.fid);
        }
        if (delFids.length) {
          const dr = await deleteFiles(delFids);
          out.deleted += dr.ok;
          if (dr.failed) out.errs.push('删除失败 ' + dr.failed + ' 个');
          log('info', t.label + '清理：递归删除非 mkv/mp4 文件 ' + dr.ok + ' 个', '');
          delFids.forEach(function (fid) { cfg.cleanup.doneFids[fid] = Date.now(); });
        }
      }
      if (t.rename) {
        const videos = files.filter(function (f) {
          return /\.(mkv|mp4)$/i.test(String(f.n || '')) && !cfg.cleanup.doneFids[f.fid];
        });
        if (videos.length) {
          const ops = LRENAME.normalizeWithDedup(videos);
          if (ops.length) {
            const rr = await LRENAME.batchRename(ops, cfg.cookie);
            out.renamed += rr.ok;
            if (rr.failed) out.errs.push('改名失败 ' + rr.failed + ' 个');
            log('info', t.label + '清理：自动改名 ' + rr.ok + ' 个（提取片名/年份/集数）', '');
          }
          videos.forEach(function (f) { cfg.cleanup.doneFids[f.fid] = Date.now(); });
        }
      }
    }
    // 只保留最近 5000 条记录，防无限增长
    const keys = Object.keys(cfg.cleanup.doneFids);
    if (keys.length > 5000) {
      keys.sort(function (a, b) { return cfg.cleanup.doneFids[a] - cfg.cleanup.doneFids[b]; });
      keys.slice(0, keys.length - 5000).forEach(function (k) { delete cfg.cleanup.doneFids[k]; });
    }
    cfg.cleanup.lastRun = Date.now();
    save();
  } catch (e) {
    out.errs.push(e.message);
    log('warn', '转存/待归档清理异常：' + e.message, '');
  }
  return out;
}


/* ---------------- 离线降级观察（watch） ----------------
 * 提交离线后登记观察，定时查 115 离线任务列表：
 * 任一版本完成 → 观察结束；
 * 某版本失败（status=-1/下载失败）或超过观察时长仍未完成（进度过半宽限 3 倍）
 * → 自动换同一电影/同一集的下一个未提交备选磁力（剔 ISO、体积降序）继续离线，
 *   直到完成或同组候选耗尽（放弃并记日志）。 */

/* 完成判定：只认状态字段（percentDone 对多文件任务会超过 1，不可靠） */
function taskDone(t) {
  return Number(t.status) === 2 || t.display_status === 'done' ||
    /完成|success/i.test(String(t.status_text || ''));
}

function taskFailed(t) {
  return Number(t.status) === -1 || t.display_status === 'failed' ||
    /失败|错误|error|fail/i.test(String(t.status_text || ''));
}

function watchKey(code, ep) { return String(code) + '|' + String(ep); }

function watchAdd(code, title, ep, hash, name, info, day) {
  const k = watchKey(code, ep);
  const w = cfg.watch[k] || { code: String(code), title: String(title), ep: String(ep), hashes: [], tries: 0 };
  if (hash && w.hashes.indexOf(hash) < 0) w.hashes.push(hash);
  if (name) w.pickedName = String(name);
  if (info) w.info = { kind: info.kind, season: info.season, from: info.from, to: info.to };
  if (day) w.day = day;
  w.submitAt = Date.now();
  w.title = String(title);
  cfg.watch[k] = w;
  pruneWatch();
}

function pruneWatch() {
  /* 清理超过 24h 的僵死观察 */
  Object.keys(cfg.watch).forEach(function (k) {
    if (Date.now() - (cfg.watch[k].submitAt || 0) > 24 * 3600000) delete cfg.watch[k];
  });
  const keys = Object.keys(cfg.watch);
  if (keys.length <= MAX_WATCH) return;
  keys.sort(function (a, b) { return (cfg.watch[a].submitAt || 0) - (cfg.watch[b].submitAt || 0); });
  keys.slice(0, keys.length - MAX_WATCH).forEach(function (k) { delete cfg.watch[k]; });
}

/* 从站点重新拉该片详情，在同一集组里按 rankSeeds 顺序找下一个未提交的候选磁力 */
async function nextCandidate(w) {
  const dj = await siteApiGated('/prod/api/v1/getVideoDetail?id=' + encodeURIComponent(w.code));
  if (!dj || dj.code !== 200 || !dj.data) throw new Error((dj && dj.message) || '详情获取失败');
  if (dj.data.need_view_verify) throw new Error('站点要求观看验证');
  /* ep 未登记时（旧任务手工纳入）从提交时的文件名反推集号 */
  const ep = (w.ep != null && w.ep !== '') ? w.ep : epKey({ zname: w.pickedName || '' });
  let grp = (dj.data.all_seeds || []).filter(function (s) { return epKey(s) === ep; });
  if (!grp.length && w.pickedName) {   // 旧观察记录的 ep 是旧格式（E1/_），按提交文件名重新归组
    const k2 = epKey({ zname: w.pickedName });
    grp = (dj.data.all_seeds || []).filter(function (s) { return epKey(s) === k2; });
  }
  const ranked = rankSeeds(grp);
  for (const s of ranked) {
    const mj = await siteApiGated('/prod/api/v1/recordMagnetView?id=' + encodeURIComponent(s.id) + '&grant=');
    const link = mj && mj.data && (mj.data.zlink || mj.data.link);
    if (!link || !/^magnet:/i.test(link)) continue;
    const h = hashOf(link);
    if (!h) continue;
    if (cfg.hashes[h]) continue;                    // 之前已转过存（含 115 已存在）
    if ((w.hashes || []).indexOf(h) >= 0) continue; // 本次观察已尝试过
    if (isBlacklisted(s.zname || s.name || '')) continue;  // 失败片黑名单：跳过
    return { seed: s, full: withDn(link, s.zname || w.title), hash: h };
  }
  return null;
}

async function watchTick(manual) {
  if (!cfg.cookie) return { skipped: 'no115' };
  if (cfg.monitor.watchOn === false) return { skipped: 'watch_off' };
  if (running) return { skipped: 'busy' };
  running = true;
  const out = { watched: 0, done: 0, degraded: 0, givenup: 0, errs: [] };
  try {
    const keys = Object.keys(cfg.watch);
    out.watched = keys.length;
    if (!keys.length) return out;
    /* 一次拿全部离线任务状态 */
    const byHash = {};
    try {
      const j = await taskLists();
      const allTasks = (j && j.tasks) || [];
      allTasks.forEach(function (t) { if (t && t.info_hash) byHash[String(t.info_hash).toLowerCase()] = t; });
      /* 失败片黑名单：扫描全部失败任务，记录片名（去广告前缀）累计失败次数。
       * 115 task_lists 只含未完成+失败，失败任务会持续出现直到手动删除，故每轮累加会重复记同一片——
       * 用 hash 级去重（cfg.failSeenHash）确保每个失败 hash 只记一次，避免虚高。 */
      try {
        cleanFailBL();
        cfg.failSeenHash = cfg.failSeenHash || {};
        allTasks.forEach(function (t) {
          if (!t || t.status !== -1 || !t.info_hash) return;
          const h = String(t.info_hash).toLowerCase();
          if (cfg.failSeenHash[h]) return;              // 该失败 hash 已记过
          cfg.failSeenHash[h] = Date.now();
          recordFail(cleanSeedName(t.name || ''));
        });
        // failSeenHash 限长，防无限增长
        const fkeys = Object.keys(cfg.failSeenHash);
        if (fkeys.length > 3000) fkeys.slice(0, fkeys.length - 3000).forEach(function (k) { delete cfg.failSeenHash[k]; });
      } catch (e) { log('warn', '失败黑名单扫描异常：' + e.message, ''); }
    } catch (e) { out.errs.push('离线列表：' + e.message); return out; }

    const watchMin = Math.max(15, Number(cfg.monitor.watchMin) || 60);
    for (const k of keys.slice()) {
      const w = cfg.watch[k];
      if (!w) continue;
      let anyDone = false, maxP = 0, vanished = false;
      w.seen = w.seen || {};
      /* 115 的 task_lists 只返回「下载中+失败」，任务完成后会从列表消失。
       * 因此：曾出现在列表、后来消失 = 已完成（vanished）。 */
      (w.hashes || []).forEach(function (h) {
        const t = byHash[h];
        if (t) {
          w.seen[h] = true;
          if (taskDone(t)) anyDone = true;
          const p = Math.min(1, Number(t.percentDone) || 0);
          if (p > maxP) maxP = p;
        } else if (w.seen[h]) {
          vanished = true;
        }
      });
      /* 【补充】hash 完成消失但从没被"看到"（服务重启/完成太快跨过轮询）→ seen 缺失导致漏判完成。
       * 115 规则：完成的任务会从列表消失。若提交超过10分钟的 hash 全部不在列表，
       * 且没有任何一个 hash 处于失败状态 → 视为已完成，避免反复换源/误放弃。 */
      if (!anyDone && !vanished && (w.hashes || []).length) {
        const submittedAgo = Date.now() - (w.submitAt || 0) > 10 * 60000;
        const anyFailed = (w.hashes || []).some(function (h) { return byHash[h] && taskFailed(byHash[h]); });
        const noneInList = (w.hashes || []).every(function (h) { return !byHash[h]; });
        if (submittedAgo && noneInList && !anyFailed) {
          vanished = true;
          log('info', '所有备选均已从离线列表移出且无失败，按完成处理', w.title);
        }
      }
      if (anyDone || vanished) {
        let doneName = '';
        (w.hashes || []).some(function (h) {
          const t = byHash[h];
          if (t && taskDone(t)) { doneName = String(t.name || '').replace(/^【[^】]*】/, ''); return true; }
          return false;
        });
        delete cfg.watch[k];
        out.done++;
        notify('offline_done', { title: w.title, name: doneName || w.pickedName });
        // 离线成功 → 登记到本地增量存量（片级 + 该集指纹）
        try { addToLocalStock(w.title, [{ name: doneName || w.pickedName || w.title }]); } catch (e) {}
        log('ok', '离线完成' + (vanished && !anyDone ? '（任务已从离线列表移出，按完成处理）' : '') + '，同集备选观察结束', w.title);
        continue;
      }
      /* 是否换源：有版本失败，或超过观察时长仍未完成（进度过半宽限 3 倍） */
      const hasFail = (w.hashes || []).some(function (h) { return byHash[h] && taskFailed(byHash[h]); });
      const limitMin = maxP >= 0.5 ? watchMin * 3 : watchMin;
      if (!hasFail && (Date.now() - (w.submitAt || 0)) < limitMin * 60000) continue;
      try {
        let gaveup = false;
        // 【额度保护】单部片换源总轮次上限：达到后放弃，不再无限换源耗额度
        if ((w.tries || 0) >= MAX_WATCH_TRIES) {
          delete cfg.watch[k];
          out.givenup++;
          if (hasFail) await requeueFailedEpisode(w);
          notify('offline_giveup', { title: w.title, reason: '换源已达上限（' + MAX_WATCH_TRIES + '轮），停止以保护额度' });
          log('warn', '换源已达 ' + MAX_WATCH_TRIES + ' 轮上限，停止换源（保护月度额度）', w.title);
          continue;
        }
        for (let att = 0; att < 3; att++) {
          const c = await nextCandidate(w);
          if (!c) { gaveup = true; break; }
          // 【额度保护】月度额度用尽则不换源
          if (!quotaOK(w.title)) { gaveup = true; break; }
          try {
            await addTask(c.full, cfg.pid);
            if (c.hash) { cfg.hashes[c.hash] = Date.now(); pruneHashes(); }
            w.hashes.push(c.hash);
            w.tries = (w.tries || 0) + 1;
            quotaInc();   // 换源也消耗一次离线额度
            w.submitAt = Date.now();
            out.degraded++;
            notify('offline_degraded', { title: w.title, reason: hasFail ? '离线失败' : '超时未完成', name: c.seed.zname, round: w.tries });
            log('warn', '离线' + (hasFail ? '失败' : '超 ' + limitMin + ' 分钟未完成（进度 ' + Math.round(maxP * 100) + '%）') + '，自动换源重试（第 ' + w.tries + ' 轮备选）', w.title + ' · ' + (c.seed.zname || ''));
            break;
          } catch (e2) {
            if (/重复|已存在|exist/i.test(e2.message)) {
              if (c.hash) { cfg.hashes[c.hash] = Date.now(); pruneHashes(); }
              w.hashes.push(c.hash);
              log('info', '备选磁力已在 115 中存在，换下一个', w.title);
              continue;
            }
            throw e2;
          }
        }
        if (gaveup) {
          delete cfg.watch[k];
          out.givenup++;
          if (hasFail) await requeueFailedEpisode(w);
          notify('offline_giveup', { title: w.title, reason: '同集备选已全部尝试仍未离线成功' });
          log('err', '同一' + (w.ep === '_' ? '部影片' : '集') + '的备选磁力已全部尝试仍未离线成功，停止换源（可手动处理）', w.title);
        }
      } catch (e) {
        /* 站点资源已不存在：永远换不了源，直接放弃观察 */
        if (/不存在|已删除|deleted|404/i.test(String(e.message))) {
          delete cfg.watch[k];
          out.givenup++;
          try { doneCovSubtract(w.code, w.ep, w.info); } catch (e) {}
          notify('offline_giveup', { title: w.title, reason: '站点资源已删除' });
          log('err', '站点资源已不存在，无法换源，停止观察（可手动处理）', w.title);
        } else {
          /* 其他站点验证/接口失败：保留观察，下轮再试 */
          out.errs.push((w.title || k) + ' 换源：' + e.message);
          if (manual) log('err', '换源失败：' + e.message, w.title);
        }
      }
    }
    pruneWatch();
  } finally {
    running = false;
    save();
  }
  if (manual) log('info', '离线降级检查完成：观察 ' + out.watched + ' · 完成 ' + out.done + ' · 换源 ' + out.degraded + ' · 放弃 ' + out.givenup + (out.errs.length ? ' · 异常 ' + out.errs.length : ''));
  return out;
}

async function tick(manual, rescan) {
  if (running) return { skipped: 'busy' };
  if (!cfg.cookie) return { skipped: 'no115' };
  if (!cfg.monitor.on) return { skipped: 'monitor_off' };
  running = true;
  /* 网盘实时目录索引（方案 2）：10 分钟缓存；刷新失败不影响本轮 */
  try { await refreshDiskIndex(false); } catch (e) {}
  /* 额度闸门：优先用 115 云下载真实剩余配额（clouddownload ?ac=get_quota_info），查不到再退回本地月度计数。
   * 用尽时整轮暂停，且绝不给当天没下成的片写 seen（下月/额度恢复后可续跑）。 */
  let qi = null;
  try { qi = await fetchOfflineQuota(); } catch (e) { qi = null; }
  if (qi) {
    quotaLeft = qi.quota;
    detectQuotaLeak(qi);
    cfg.cloudQuota = { quota: qi.quota, total: qi.total, at: Date.now() };
  } else quotaLeft = null;
  if ((qi && qi.quota <= 0) || (!qi && quotaState().count >= MONTHLY_QUOTA)) {
    running = false;
    if (manual) log('warn', '云下载额度已用尽（' + (qi ? '剩余 0/' + qi.total : quotaState().count + '/' + MONTHLY_QUOTA) + '），暂停处理，等下月恢复', '');
    return { skipped: 'quota_exhausted' };
  }
  /* 站点登录态保活（>24h 有效时零开销直接跳过） */
  try { await ensureSiteToken(); } catch (e) { /* 保活失败不阻断本轮 */ }
  cfg.lastRun = Date.now();
  const out = { added: 0, items: 0, errs: [], seeded: false, rescanned: false };
  /* 每 30 分钟：把「云下载」里已经下完的孤儿文件夹搬回「待归档」
   * （21:16 前旧配置 wp_path_id 无效，115 把任务落到了默认云下载目录） */
  try {
    if (!cfg.lastMoveCloud || Date.now() - Number(cfg.lastMoveCloud) > 30 * 60 * 1000) {
      cfg.lastMoveCloud = Date.now();
      const mv = await moveCloudToArchive({});
      if (mv && mv.moved) out.movedCloud = mv.moved;
    }
  } catch (e) { /* 云下载搬运失败不影响本轮 */ }
  let budget = Math.max(1, Number(cfg.monitor.maxPerRun) || 5);   // 整轮共享预算
  cfg.retry = cfg.retry || [];
  const ranCodes = new Set();   // 本轮已处理过的片（防同一轮里重试/续跑/新片重复处理）
  try {
    if (rescan) {
      cfg.seen = {};                               // 重扫：清空已处理记录，靠 hash 去重避免重复提交
      out.rescanned = true;
      log('info', '开始重扫：清空已处理记录，已转过存的不会重复提交');
    }
    const branches = (cfg.monitor.branches && cfg.monitor.branches.length ? cfg.monitor.branches : [1]);
    /* 第一轮：把现有列表整体记为基线，只看不转存 */
    if (!cfg.monitor.seeded) {
      let base = 0, baseMaxEzt = 0;
      for (const sc of branches) {
        try {
          const j = await siteApi('/prod/api/v1/getTList?sc=' + sc + '&page=1&limit=20');
          if (!j || j.code !== 200 || !j.data) continue;
          ((j.data.list || j.data.data) || []).forEach(function (r) {
            const code = codeOf(r);
            const ezt = Number(r.ezt) || 0;
            if (ezt > baseMaxEzt) baseMaxEzt = ezt;
            if (code && !cfg.seen[code]) {
              cfg.seen[code] = Date.now();
              cfg.seenEzt[code] = Math.max(Number(cfg.seenEzt[code]) || 0, ezt);
              base++;
            }
          });
        } catch (e) { out.errs.push('基线 sc' + sc + ': ' + e.message); }
      }
      pruneSeen();
      if (baseMaxEzt > 0) cfg.monitor.scanWatermark = baseMaxEzt;
      cfg.monitor.seeded = true;
      out.seeded = true;
      const baseCodes = Object.keys(cfg.seen);
      log('info', '监控基线已建立（' + base + ' 条存量不转存：' + baseCodes.slice(0, 8).join(',') + '），之后只转存新片');
      save();
      return out;
    }

    /* 先重试之前失败的（最多 3 次） */
    for (const r of cfg.retry.slice()) {
      if (budget <= 0 || quotaState().count >= MONTHLY_QUOTA) break;
      try {
        const n = await processItem(r.code, r.title, { ezt: r.ezt, day: r.day });
        ranCodes.add(r.code);
        cfg.retry = cfg.retry.filter(function (x) { return x !== r; });
        out.items++; out.added += n;
        if (cfg.pendingTitles[r.code]) {
          const pt = cfg.pendingTitles[r.code];
          pt.ezt = Math.max(Number(pt.ezt) || 0, Number(r.ezt) || 0);
        } else markSeenProcessed(r.code, r.ezt);
        budget -= 1;
      } catch (e) {
        r.tries = (r.tries || 0) + 1;
        if (r.tries >= 3) {
          cfg.retry = cfg.retry.filter(function (x) { return x !== r; });
          log('err', r.title + ' 连续 3 次失败，放弃：' + e.message, r.title);
        } else {
          out.errs.push(r.title + ': ' + e.message);
        }
        budget -= 1;
      }
    }

    /* 续跑上轮因“每部每轮最多提交 N 个”而排队的片（先于新片，避免排队片永远轮不上） */
    for (const code of Object.keys(cfg.pendingTitles || {})) {
      if (budget <= 0 || quotaState().count >= MONTHLY_QUOTA) break;
      if (ranCodes.has(code)) continue;
      const p = cfg.pendingTitles[code];
      if (!p) continue;
      ranCodes.add(code);
      out.items++;
      try {
        const n = await processItem(code, p.title, { ezt: p.ezt, day: p.day });
        out.added += n;
        if (n === 0 && quotaState().count < MONTHLY_QUOTA) delete cfg.pendingTitles[code];   // 没提交 = 窗口/存量提前返回，队列结束
        if (!cfg.pendingTitles[code]) { markSeenProcessed(code, p.ezt); pruneSeen(); }
        budget -= 1;
      } catch (e) {
        p.tries = (p.tries || 0) + 1;
        if (p.tries >= 3) {
          delete cfg.pendingTitles[code];
          markSeenProcessed(code, p.ezt);
          log('err', p.title + ' 续跑连续 3 次失败，放弃：' + e.message, p.title);
        } else {
          out.errs.push(p.title + ' 续跑：' + e.message);
        }
        budget -= 1;
      }
    }

    /* 再扫各分类的新片/更新（多页补扫）：
     * - 第 1 页照旧；
     * - 若第 1 页最新 ezt 比上次扫描水位 scanWatermark 更新，则继续翻页，直到翻到旧水位或页数上限；
     * - 第 2 页起只取 ezt > 旧水位的行，避免把历史旧片当新片；
     * - 只有本轮把候选全部处理完且补扫到达旧水位，才推进水位；否则下轮重扫同一段（已处理会被 seen 跳过）。 */
    const oldMark = Number(cfg.monitor.scanWatermark) || 0;
    const isFirstScan = !oldMark;
    const maxPages = Math.min(30, Math.max(1, Number(cfg.monitor.maxScanPages) || 6));
    let maxEztSeen = oldMark;
    let scanOk = true;
    for (const sc of branches) {
      if (budget <= 0 || quotaState().count >= MONTHLY_QUOTA) { scanOk = false; break; }
      const now = Date.now();
      const rowsAll = [];
      let page = 1, reachedOld = false, limitHit = false;
      while (page <= maxPages) {
        const j = await siteApi('/prod/api/v1/getTList?sc=' + sc + '&page=' + page + '&limit=20');
        if (!j || j.code !== 200 || !j.data) throw new Error((j && j.message) || '最新资源接口无数据');
        const rows = ((j.data.list || j.data.data) || []);
        rows.forEach(function (r) {
          if (page === 1 || (Number(r.ezt) || 0) > oldMark) rowsAll.push(r);
        });
        let pageMax = 0, pageMin = Infinity;
        rows.forEach(function (r) {
          const ezt = Number(r.ezt) || 0;
          if (ezt > pageMax) pageMax = ezt;
          if (ezt > 0 && ezt < pageMin) pageMin = ezt;
        });
        if (pageMax > maxEztSeen) maxEztSeen = pageMax;
        if (rows.length < 20) { reachedOld = true; break; }
        if (page === 1) {
          if (isFirstScan || pageMax <= oldMark || pageMin <= oldMark) { reachedOld = true; break; }
        } else if (pageMin <= oldMark) { reachedOld = true; break; }
        if (page >= maxPages) { limitHit = true; break; }
        page++;
      }
      if (!reachedOld && limitHit) {
        scanOk = false;
        out.errs.push('分类 ' + sc + ' 补扫达到页数上限（' + maxPages + ' 页），可能还有更早资源未扫到，可调大 maxScanPages');
      }
      const freshMap = {};
      rowsAll.forEach(function (r) {
        const code = codeOf(r);
        if (!code) return;
        const rec = freshMap[code] || (freshMap[code] = { code: code, title: r.title || r.zname || code, ezt: 0, day: '' });
        const ezt = Number(r.ezt) || 0;
        if (ezt > rec.ezt) { rec.ezt = ezt; rec.day = dayOfEzt(ezt); }
      });
      const fresh = [];
      Object.keys(freshMap).forEach(function (code) {
        const it = freshMap[code];
        if (cfg.pendingTitles[code]) return;
        if (cfg.retry.some(function (x) { return x.code === code; })) return;
        if (ranCodes.has(code)) return;
        if (cfg.seen[code]) {
          /* 已处理作品：只有当列表里出现更新的资源行（ezt 更大，如新集/新版本）时，才重新处理；
           * 重新处理时靠 doneCov（已提交集覆盖）与 hash 去重，只补没下过的集。 */
          const se = Number((cfg.seenEzt || {})[code]) || 0;
          if (!(it.ezt > 0 && it.ezt > se)) return;
        }
        fresh.push(it);
      });
      for (const it of fresh) {
        if (budget <= 0 || quotaState().count >= MONTHLY_QUOTA) { scanOk = false; break; }
        out.items++;
        try {
          out.added += await processItem(it.code, it.title, { ezt: it.ezt, day: it.day });
          if (cfg.pendingTitles[it.code]) {
            cfg.pendingTitles[it.code].ezt = Math.max(Number(cfg.pendingTitles[it.code].ezt) || 0, Number(it.ezt) || 0);
          } else {
            markSeenProcessed(it.code, it.ezt);   // 排完才记已处理，否则等续跑
          }
          pruneSeen();
          budget -= 1;
        } catch (e) {
          const dup = cfg.retry.find(function (x) { return x.code === it.code; });
          if (!dup) cfg.retry.push({ code: it.code, title: it.title, tries: 1, at: now, ezt: it.ezt, day: it.day });
          out.errs.push(it.title + ': ' + e.message);
          budget -= 1;
        }
      }
    }
    if (scanOk && maxEztSeen > oldMark) cfg.monitor.scanWatermark = maxEztSeen;
    if (cfg.retry.length) save();
    if (manual) log('info', '手动检查完成，新增 ' + out.added + ' 条离线任务' + (cfg.retry.length ? '，' + cfg.retry.length + ' 条待重试' : ''));
  } catch (e) {
    if (manual) log('err', '检查失败：' + e.message);
    out.errs.push(e.message);
  } finally {
    running = false;
    save();
  }
  return out;
}

/* ---------------- 对外接口 ---------------- */

/* 保存 Cookie（首次会生成 token 一次性返回给页面） */
/* ---------------- 115 二维码登录（后台自动提取 Cookie，用户只需手机扫码） ----------------
 * 用户提供不了 Cookie 时的最简路径：AI 调 qrLoginToken 拿二维码 → 用户用 115 App 扫码 →
 * AI 轮询 qrLoginStatus 确认 → 调 qrLoginConfirm 拿 Cookie → setConfig 自动保存。
 * 用 115 官方 qrcodeapi/passportapi，无需账号密码、无需 F12、不受 webapi WAF 拦截。 */
async function qrLoginToken() {
  const r = await raw('https://qrcodeapi.115.com/api/1.0/web/1.0/token', { headers: { 'User-Agent': UA_PC } });
  const j = parseJson(r.text);
  if (!(j && j.state === 1 && j.data && j.data.uid)) throw new Error((j && j.message) || '获取二维码失败');
  return { uid: j.data.uid, time: j.data.time, sign: j.data.sign,
           scanUrl: j.data.qrcode || ('https://115.com/scan/dg-' + j.data.uid) };
}
async function qrLoginStatus(uid, time, sign) {
  // get/status 是长轮询接口，可能等 30s+，单独用更长超时（raw 写死 20s 不够）
  const q = new URLSearchParams({ uid: String(uid), time: String(time), sign: String(sign) });
  const text = await new Promise(function (resolve, reject) {
    const req = https.get('https://qrcodeapi.115.com/get/status/?' + q.toString(), { headers: { 'User-Agent': UA_PC }, timeout: 60000 }, function (res) {
      const chunks = []; res.on('data', function (c) { chunks.push(c); });
      res.on('end', function () { resolve(Buffer.concat(chunks).toString('utf8')); });
    });
    req.on('timeout', function () { req.destroy(); reject(new Error('查询扫码状态超时')); });
    req.on('error', reject);
  });
  const j = parseJson(text);
  if (!(j && j.state === 1)) throw new Error((j && j.message) || '查询扫码状态失败');
  const d = j.data || {};
  // 未扫码 data 为空；已扫码待确认返回 uid+...；已确认返回带登录凭证
  return { scanned: !!(d && Object.keys(d).length), status: Number(d.status || 0), data: d };
}
async function qrLoginConfirm(uid) {
  const form = new URLSearchParams({ app: 'web', account: String(uid) });
  const r = await raw('https://passportapi.115.com/app/1.0/web/1.0/login/qrcode/', {
    method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded', 'User-Agent': UA_PC, Referer: 'https://115.com/' }, body: form.toString()
  });
  const j = parseJson(r.text);
  if (!(j && j.state === 1 && j.data)) throw new Error((j && j.message) || '确认登录失败');
  const d = j.data;
  // 115 返回 cookie 字段（不同版本字段名可能是 cookie / cookies / 直接对象）
  let cookie = '';
  if (typeof d.cookie === 'string') cookie = d.cookie;
  else if (d.cookies) cookie = typeof d.cookies === 'string' ? d.cookies : Object.entries(d.cookies).map(function (e) { return e[0] + '=' + e[1]; }).join('; ');
  else if (d.UID && d.USERSESSIONID) cookie = 'UID=' + d.UID + '; USERSESSIONID=' + d.USERSESSIONID + (d.CID ? '; CID=' + d.CID : '') + (d.KID ? '; KID=' + d.KID : '');
  if (!cookie) throw new Error('扫码成功但未取到 Cookie，请手动提供 Cookie');
  return { cookie: cookie, uid: d.UID || uid };
}

async function setConfig(cookie) {
  const old = cfg.cookie;
  cfg.cookie = String(cookie || '').trim();
  if (!/^[\w-]+=[^;]+/.test(cfg.cookie.replace(/\s/g, ''))) throw new Error('Cookie 格式不对');
  try {
    await checkCookie();
  } catch (e) {
    cfg.cookie = old;
    throw e;
  }
  if (!cfg.token) cfg.token = crypto.randomBytes(12).toString('hex');
  save();
  log('info', '已绑定 115 账号');
  return { token: cfg.token, user: cfg.user };
}

function setMonitor(patch) {
  const p = patch || {};
  if (p.branches && Array.isArray(p.branches)) cfg.monitor.branches = p.branches.map(Number).filter(x => x >= 1 && x <= 9).slice(0, 5);
  if (p.everyMin != null) cfg.monitor.everyMin = Math.min(120, Math.max(5, Number(p.everyMin) || 10));
  if (p.maxPerRun != null) cfg.monitor.maxPerRun = Math.min(20, Math.max(1, Number(p.maxPerRun) || 5));
  if (p.seeds === 'all' || p.seeds === 'first') cfg.monitor.seeds = p.seeds;
  if (p.watchMin != null) cfg.monitor.watchMin = Math.min(360, Math.max(15, Number(p.watchMin) || 60));
  if (p.releaseDays != null) {
    cfg.monitor.releaseDays = Math.min(3650, Math.max(0, Number(p.releaseDays) || 0));
    log('info', cfg.monitor.releaseDays > 0 ? '上映日期窗口已设为最近 ' + cfg.monitor.releaseDays + ' 天' : '上映日期窗口已关闭（不过滤上映日期）');
  }
  if (p.maxEpisodesPerTitle != null) {
    cfg.monitor.maxEpisodesPerTitle = Math.min(200, Math.max(1, Number(p.maxEpisodesPerTitle) || 3));
    log('info', '每部每轮最多提交 ' + cfg.monitor.maxEpisodesPerTitle + ' 个离线任务，其余自动排队下轮继续');
  }
  if (p.maxScanPages != null) {
    cfg.monitor.maxScanPages = Math.min(30, Math.max(1, Number(p.maxScanPages) || 6));
    log('info', '补扫页数上限已设为每分类 ' + cfg.monitor.maxScanPages + ' 页');
  }
  if (p.contentReleaseDays != null) {
    cfg.monitor.contentReleaseDays = Math.min(3650, Math.max(0, Number(p.contentReleaseDays) || 0));
    log('info', cfg.monitor.contentReleaseDays > 0 ? '上映日期窗口已设为最近 ' + cfg.monitor.contentReleaseDays + ' 天（动漫剧集豁免）' : '上映日期窗口已关闭');
  }
  if (p.minSeedMB != null) {
    cfg.monitor.minSeedMB = Math.max(0, Number(p.minSeedMB) || 0);
    log('info', cfg.monitor.minSeedMB > 0 ? '小于 ' + cfg.monitor.minSeedMB + 'MB 的种子不离线' : '已关闭最小体积限制');
  }
  if (p.animeAirDays != null) {
    cfg.monitor.animeAirDays = Math.min(3650, Math.max(1, Number(p.animeAirDays) || 30));
    log('info', '动漫连载校验的“最近播出”窗口已设为 ' + cfg.monitor.animeAirDays + ' 天');
  }
  if (p.onlyTodayUpdates != null) {
    cfg.monitor.onlyTodayUpdates = p.onlyTodayUpdates !== false;
    log('info', cfg.monitor.onlyTodayUpdates ? '只离线当天更新的磁力链接（电影/电视剧/动漫）' : '已关闭“只离线当天更新”，恢复按时间窗口处理旧种子');
  }
  if (p.requireNewFlag != null) {
    cfg.monitor.requireNewFlag = p.requireNewFlag !== false;
    log('info', cfg.monitor.requireNewFlag ? 'new=1 已设为硬条件（只取站点标记的新资源）' : '已关闭 new=1 硬条件');
  }
  if (p.blockMovieIfInStock != null) {
    cfg.monitor.blockMovieIfInStock = p.blockMovieIfInStock !== false;
    log('info', cfg.monitor.blockMovieIfInStock ? '电影在网盘已有整片时跳过离线（省配额）' : '已关闭电影片级拦截');
  }
  if (p.skipJapaneseAnime != null) {
    cfg.monitor.skipJapaneseAnime = p.skipJapaneseAnime !== false;
    log('info', cfg.monitor.skipJapaneseAnime ? '日本动漫不再离线（跳过）' : '已允许日本动漫离线');
  }
  if (p.watchOn != null) {
    cfg.monitor.watchOn = p.watchOn === true;
    log('info', cfg.monitor.watchOn ? '离线失败自动换源已开启' : '离线失败自动换源已关闭');
  }
  if (p.on != null) {
    const turning = !!p.on;
    if (turning && !cfg.monitor.on) cfg.monitor.seeded = false;   // 重新开启时重记基线
    cfg.monitor.on = turning;
    log('info', turning ? '自动转存已开启（每 ' + cfg.monitor.everyMin + ' 分钟检查）' : '自动转存已关闭');
  }
  save();
  arm();
  return { monitor: Object.assign({}, cfg.monitor) };
}

/* 待归档(磁力离线目录)判定：该目录下的文件一律不改名（用户要求 2026-12-19，硬规则）。
 * 无论配置如何变化（比如 sharePid 被误设成与 pid 相同），只要目标目录是待归档就拒绝改名。 */
function isArchiveTarget(pid) {
  return !!(cfg && cfg.pid && String(pid) === String(cfg.pid));
}

function setShareFolder(pid, folder) {
  const s = String(pid == null ? '0' : pid).trim();
  cfg.sharePid = /^\d+$/.test(s) ? s : '0';
  cfg.shareFolder = String(folder || '').slice(0, 120);
  save();
  log('info', '分享链接转存目录已设为「' + (cfg.shareFolder || '根目录') + '」');
  return { sharePid: cfg.sharePid, shareFolder: cfg.shareFolder };
}

function setFolder(pid, folder) {
  const s = String(pid == null ? '0' : pid).trim();
  cfg.pid = /^\d+$/.test(s) ? s : '0';             // 保持字符串，避免大数精度丢失
  cfg.folder = String(folder || '').slice(0, 120);
  save();
  log('info', '离线保存目录已设为「' + (cfg.folder || '根目录') + '」');
  return { pid: cfg.pid, folder: cfg.folder };
}

/* 页面送来的站点 token：校验 JWT 结构与 app_id 再收，防止乱写破坏监控；
 * 账号锁定：一旦收到过 token，就只接受同一 user_id 的续期，
 * 防止知道网址的人用其他账号 token 覆盖监控身份 */
function setSiteToken(t) {
  if (!t || typeof t !== 'string') return false;
  const parts = t.trim().split('.');
  if (parts.length !== 3) return false;
  let uid = '';
  let expNew = 0;
  try {
    const p = JSON.parse(Buffer.from(parts[1], 'base64').toString('utf8'));
    if (p.app_id !== APP_ID) return false;
    if (!(Number(p.exp) > Math.floor(Date.now() / 1000))) return false;
    uid = String(p.user_id || p.id || '');
    expNew = Number(p.exp) || 0;
  } catch (e) { return false; }
  if (!cfg) { try { load(); } catch (e) { return false; } }
  if (!cfg) return false;
  if (!cfg.siteUid && cfg.siteToken) {
    try {
      const old = JSON.parse(Buffer.from(cfg.siteToken.split('.')[1], 'base64').toString('utf8'));
      cfg.siteUid = String(old.user_id || old.id || '');
    } catch (e) { /* 旧 token 解不出就现场锁定新 uid */ }
  }
  if (cfg.siteUid && uid && cfg.siteUid !== uid) {
    log('err', 'site-token 账号不一致（' + uid + '≠' + cfg.siteUid + '），已拒绝');
    return false;
  }
  /* 回退保护：页面拿着旧 token（未续登）同步时不许覆盖更新的 token */
  const expOld = siteTokenExp();
  if (expOld && expNew && expNew < expOld) {
    if (!setSiteToken._lastNoise || Date.now() - setSiteToken._lastNoise > 5 * 60000) {
      setSiteToken._lastNoise = Date.now();
      log('info', '收到过期更早的站点 token（页面未续登），已忽略（同类日志 5 分钟内合并）');
    }
    return false;
  }
  if (uid && !cfg.siteUid) cfg.siteUid = uid;
  cfg.siteToken = t.trim();
  save();
  return true;
}

function unbind() {
  cfg.cookie = '';
  cfg.user = null;
  cfg.monitor.on = false;
  cfg.monitor.seeded = false;
  save();
  log('info', '已解除 115 绑定');
}

/* 运行时登记/补登降级观察（免停服）：{ code, title, ep, hashes, name, submitAt(ms,可缺省=现在) } */
function watchRegister(e) {
  if (!e || !e.code) throw new Error('缺少 code（站点资源 id）');
  const ep = (e.ep != null && e.ep !== '') ? String(e.ep) : '_';
  const k = watchKey(e.code, ep);
  const w = cfg.watch[k] || { code: String(e.code), title: String(e.title || ''), ep: ep, hashes: [], tries: 0 };
  if (e.title) w.title = String(e.title);
  String(e.hashes || '').split(/[^0-9a-zA-Z]+/).forEach(function (h) {
    if (h && w.hashes.indexOf(h.toLowerCase()) < 0) w.hashes.push(h.toLowerCase());
  });
  if (e.name) w.pickedName = String(e.name);
  const sa = Number(e.submitAt) || 0;
  w.submitAt = sa > 1e12 ? sa : (sa ? sa * 1000 : Date.now());   // 兼容秒/毫秒时间戳
  cfg.watch[k] = w;
  pruneWatch();
  save();
  log('info', '手工登记离线观察（' + w.hashes.length + ' 个 hash，提交 ' + new Date(w.submitAt).toTimeString().slice(0, 5) + '）', w.title);
  return w;
}

function status() {
  return {
    on: !!cfg.cookie,
    user: cfg.user,
    pid: cfg.pid,
    sharePid: cfg.sharePid,
    shareFolder: cfg.shareFolder,
    renamePolicy: { share: RENAME_ON_SHARE, archive: RENAME_ON_ARCHIVE, archivePid: cfg.pid, sharePid: cfg.sharePid },
    folder: cfg.folder,
    monitor: Object.assign({}, cfg.monitor),
    lastRun: cfg.lastRun || 0,
    siteExp: siteTokenExp(),
    retry: (cfg.retry || []).length,
    watch: Object.keys(cfg.watch || {}).length,
    log: cfg.log.slice(0, 30),
    added: Object.keys(cfg.hashes).length,
    cloudQuota: cfg.cloudQuota || null
  };
}

function arm() {
  if (timer) clearInterval(timer);
  timer = setInterval(function () { tick(false).catch(function () {}); }, Math.max(5, Number(cfg.monitor.everyMin) || 10) * 60000);
}

function start() {
  load();
  arm();
  /* 启动时打印改名策略（持久化规则核对点，重启后看日志即可确认） */
  try {
    log('info', '改名策略：资源库转存(' + (cfg.shareFolder || cfg.sharePid || '-') + ')='
      + (RENAME_ON_SHARE ? '改名' : '不改名') + ' · 待归档(' + (cfg.folder || cfg.pid || '-') + ')='
      + (RENAME_ON_ARCHIVE ? '改名' : '不改名（硬规则）') + ' · 同目录防护=' + (String(cfg.sharePid) === String(cfg.pid) ? '已触发(同目录,不扫)' : 'ok'), '');
  } catch (e) {}
  setInterval(function () { watchTick(false).catch(function () {}); }, 5 * 60000);   // 每 5 分钟查一次离线降级
  setInterval(function () { cleanupArchive(false).catch(function () {}); }, 5 * 60000); // 每 5 分钟清理：资源库转存改名（待归档不动）
  setTimeout(function () { tick(false).catch(function () {}); }, 25000);             // 启动半分钟后先跑一轮监控
  setTimeout(function () { watchTick(false).catch(function () {}); }, 40000);        // 启动 40 秒后先查一轮降级
  setTimeout(function () { cleanupArchive(false).catch(function () {}); }, 50000);   // 启动 50 秒后先清理一轮待归档
  try { LTMDB.load(); } catch (e) {}
  setInterval(function () { try { LTMDB.saveCache(); } catch (e) {} }, 5 * 60000);   // 每 5 分钟落盘 TMDB 缓存
}

module.exports = {
  start: start, load: load, save: save, token: token,
  setConfig: setConfig, setMonitor: setMonitor, setFolder: setFolder, setShareFolder: setShareFolder,
  qrLoginToken: qrLoginToken, qrLoginStatus: qrLoginStatus, qrLoginConfirm: qrLoginConfirm,
  setSiteToken: setSiteToken, unbind: unbind, status: status,
  tick: tick, watchTick: watchTick, watchRegister: watchRegister, fetchOfflineQuota: fetchOfflineQuota, dirList: dirList, addTask: addTask,
  cleanupArchive: cleanupArchive, cleanupFailedTasks: cleanupFailedTasks, moveCloudToArchive: moveCloudToArchive, detectQuotaLeak: detectQuotaLeak, deleteFiles: deleteFiles, searchMagnets: searchMagnets, searchMagnetsGrouped: searchMagnetsGrouped, searchNetdisks: searchNetdisks,
  addToLocalStock: addToLocalStock, removeFromLocalStock: removeFromLocalStock, isFilmInStock: isFilmInStock, stockFingerprintHit: stockFingerprintHit, loadStock: loadStock, loadFilmStock: loadFilmStock,
  searchMagnetsLocal: searchMagnetsLocal,
  pickBest: pickBest, seedSizeMB: seedSizeMB, isIsoSeed: isIsoSeed, isIsoFile: isIsoFile, isVideoFile: isVideoFile, isTsFile: isTsFile, hasTitleInName: hasTitleInName, yearsInText: yearsInText, isAnimeShare: isAnimeShare, isAnimeMovie: isAnimeMovie, epKey: epKey, parseEpKey: parseEpKey, releaseWithin: releaseWithin,
  siteExp: siteTokenExp, ensureSiteToken: ensureSiteToken, siteApiGated: siteApiGated,
  fetchLoginCaptcha: fetchLoginCaptcha, loginSite: loginSite,
  parseShareLinks: parseShareLinks, shareWalk: shareWalk, saveShare: saveShare, fmtSize: fmtSize,
  setNotify: setNotify,
  autoLogin: autoLogin, aiAnswerCaptcha: aiAnswerCaptcha,
  processItem: processItem, officialUpdateGate: officialUpdateGate, movieOfficialGate: movieOfficialGate,
  stockFingerprint: stockFingerprint, stockFingerprintCandidates: stockFingerprintCandidates, refreshDiskIndex: refreshDiskIndex, diskIndexHit: diskIndexHit, filmExactInStock: filmExactInStock, stockNorm: stockNorm, filmNorm: filmNorm,
  isArchiveTarget: isArchiveTarget
};
