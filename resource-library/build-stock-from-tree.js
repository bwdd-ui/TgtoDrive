#!/usr/bin/env node
/* 从 115 影库目录树导出构建存量库：
 *   stock-fingerprints.json  —— 每个视频文件的「片名|年份|SxxExx/MOVIE」指纹
 *   115片级存量.json          —— 片级存量（片名归一化，来自标题目录）
 * 用法: node build-stock-from-tree.js <tree.txt> [--write]
 * 目录树格式：每层以「| 」缩进，「|-名称」；根行为 `|——根目录`。
 * 注意：本脚本只重建「新树」存量（上面三份文件）；旧库兜底文件
 *   stock-fingerprints-legacy.json / 115片级存量-legacy.json 保持不动，lib115 会「新树优先 + 旧库兜底」合并。
 */
const fs = require('fs');
const path = require('path');
const L = require('./lib115.js');

const VIDEO = /\.(mp4|mkv|avi|mov|wmv|flv|ts|m2ts|mts|mpeg|mpg|mpe|webm|rmvb|rm|vob|m4v|3gp|3g2|ogv|asf|f4v|divx|tp|trp)$/i;
const file = process.argv[2];
if (!file) { console.error('usage: node build-stock-from-tree.js <tree.txt> [--write]'); process.exit(1); }
const write = process.argv.includes('--write');
const lines = fs.readFileSync(file, 'utf8').replace(/^\uFEFF/, '').split(/\r?\n/);

const stack = [];
const fps = new Set();
const films = new Set();
const yearsByTitle = {};   /* 片名（stockNorm）→ [年份]：给无年份文件名的分享补年份做存量去重 */
let videoCount = 0, noFp = 0, otherRoot = 0;
for (const line of lines) {
  if (!line.trim()) continue;
  const depth = (line.match(/\|/g) || []).length - 1;
  const m = line.match(/-(.+)$/);
  if (!m) continue;
  const name = m[1].trim();
  if (!name) continue;
  stack[depth] = name;
  stack.length = depth + 1;
  if (stack[1] !== '影库') { otherRoot++; continue; }   /* 只要影库子树 */
  /* 标题目录在 depth 4：影库/<分类>/<子类>/<片名 (年份) {tmdb-xxx}> */
  if (stack.length > 4) {
    const t = L.filmNorm(stack[4]);
    if (t) films.add(t);
    const ys = (String(stack[4]).match(/\b(19[6-9]\d|20[0-4]\d)\b/g) || []).map(Number);
    const k = L.stockNorm(stack[4]);
    if (k && ys.length) {
      if (!yearsByTitle[k]) yearsByTitle[k] = [];
      ys.forEach(y => { if (!yearsByTitle[k].includes(y)) yearsByTitle[k].push(y); });
    }
  }
  if (!VIDEO.test(name)) continue;
  videoCount++;
  const fp = L.stockFingerprint(name);
  if (fp) fps.add(fp); else noFp++;
}
console.log('视频文件:', videoCount, '| 生成指纹:', fps.size, '| 无指纹(缺年份):', noFp, '| 片级标题:', films.size, '| 非影库行:', otherRoot);
if (write) {
  const dir = path.join(__dirname, 'server-data');
  const writeAtomic = (name, obj) => {
    const tmp = path.join(dir, name + '.tmp');
    fs.writeFileSync(tmp, JSON.stringify(obj));
    fs.renameSync(tmp, path.join(dir, name));
  };
  writeAtomic('stock-fingerprints.json', Array.from(fps));
  writeAtomic('115片级存量.json', Array.from(films).map(t => ({ t })));
  writeAtomic('影库片名年份.json', yearsByTitle);
  console.log('已写入:', path.join(dir, 'stock-fingerprints.json'), path.join(dir, '115片级存量.json'), path.join(dir, '影库片名年份.json'));
}
