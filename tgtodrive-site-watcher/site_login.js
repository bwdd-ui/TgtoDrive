#!/usr/bin/env node
/*
 * Site login helper for the 0bt0 ("不太灵") API.
 * Reads SITE_BASE / SITE_ACCOUNT / SITE_PASSWORD from the environment (never argv),
 * solves the arithmetic login captcha with the reference project's local OCR,
 * then prints {"token": "...", "exp": <unix-seconds>} on stdout.
 */
'use strict';

const LIBEQ = require('./libeq.js');

const BASE = (process.env.SITE_BASE || 'https://www.0bt0.com').replace(/\/+$/, '');
const ACCOUNT = process.env.SITE_ACCOUNT || '';
const PASSWORD = process.env.SITE_PASSWORD || '';
const APP_ID = '83768d9ad4';
const IDENTITY = '23734adac0301bccdcb107c4aa21f96c';
const UA = 'Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130 Mobile Safari/537.36';

function headers() {
  return { Referer: BASE + '/', 'User-Agent': UA, Accept: 'application/json' };
}

async function getJson(url) {
  const res = await fetch(url, { headers: headers() });
  const text = await res.text();
  try {
    return JSON.parse(text);
  } catch (_) {
    throw new Error('non-json response: ' + text.slice(0, 160));
  }
}

async function fetchCaptcha() {
  const url = `${BASE}/prod/api/v1/getCaptcha?app_id=${APP_ID}&identity=${IDENTITY}&_=${Date.now()}`;
  const json = await getJson(url);
  const data = json && json.data;
  if (!data || !data.img || !data.key) throw new Error('captcha unavailable');
  const m = /^data:image\/(\w+);base64,(.+)$/.exec(String(data.img));
  if (!m) throw new Error('unexpected captcha format');
  return { key: String(data.key), image: Buffer.from(m[2], 'base64') };
}

function tokenExp(token) {
  try {
    const payload = token.split('.')[1];
    const decoded = JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
    return Number(decoded.exp) || 0;
  } catch (_) {
    return 0;
  }
}

async function login(key, code) {
  const params = new URLSearchParams({
    app_id: APP_ID,
    identity: IDENTITY,
    code: String(code),
    key: String(key),
    username: ACCOUNT,
    password: PASSWORD,
    _: String(Date.now()),
  });
  const json = await getJson(`${BASE}/prod/api/v1/login?${params.toString()}`);
  if (json && json.success && json.data && json.data.access_token) {
    return String(json.data.access_token);
  }
  throw new Error((json && (json.message || json.msg)) || 'login rejected');
}

async function main() {
  if (!ACCOUNT || !PASSWORD) throw new Error('SITE_ACCOUNT/SITE_PASSWORD missing');
  let lastError = '';
  for (let attempt = 0; attempt < 5; attempt += 1) {
    try {
      const captcha = await fetchCaptcha();
      const result = LIBEQ.recognizeEquation(captcha.image);
      if (!result || result.answer == null) {
        lastError = 'captcha OCR failed';
        continue;
      }
      const token = await login(captcha.key, result.answer);
      process.stdout.write(JSON.stringify({ token, exp: tokenExp(token), text: result.text || '' }) + '\n');
      return;
    } catch (error) {
      lastError = error && error.message ? error.message : String(error);
    }
  }
  throw new Error(lastError || 'login failed');
}

main().catch((error) => {
  process.stderr.write('site-login failed: ' + (error && error.message ? error.message : String(error)) + '\n');
  process.exit(1);
});