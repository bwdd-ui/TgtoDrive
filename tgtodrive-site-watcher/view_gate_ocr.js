'use strict';
const fs = require('fs');
const gate = require('./libgate');
const file = process.argv[2];
if (!file) { process.stderr.write('missing image file\n'); process.exit(1); }
try {
  const buf = fs.readFileSync(file);
  const r = gate.recognize(buf);
  process.stdout.write(JSON.stringify(r || {}));
} catch (e) {
  process.stderr.write(String(e && e.message || e));
  process.exit(1);
}
