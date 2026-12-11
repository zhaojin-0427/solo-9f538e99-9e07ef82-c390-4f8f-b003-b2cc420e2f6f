'use strict';
// Entry point: open the store, recover, then listen.

const path = require('node:path');
const { Store } = require('./store');
const { createServer } = require('./server');

const dataDir = process.env.DATA_DIR || path.join(process.cwd(), 'data');
const port = Number(process.env.PORT || 8080);
const host = process.env.HOST || '0.0.0.0';
// Written once the store is recovered and the listener is up; readiness probes
// and the acceptance harness can watch for it instead of polling races.
const readyFile = process.env.READY_FILE || '';

function log(msg) {
  process.stdout.write(`${new Date().toISOString()} ${msg}\n`);
}

async function main() {
  const store = new Store(dataDir, log);
  const t0 = Date.now();
  await store.open();
  log(`store ready in ${Date.now() - t0}ms at ${dataDir}`);
  const server = createServer(store, { slowMs: 200 });
  server.on('error', (err) => { log(`server error: ${err.message}`); process.exit(1); });
  server.listen(port, host, () => {
    log(`listening on ${host}:${port}`);
    if (readyFile) {
      try {
        const fs = require('node:fs');
        fs.writeFileSync(readyFile, JSON.stringify({ pid: process.pid, port, at: Date.now() }));
      } catch (err) { log(`ready file failed: ${err.message}`); }
    }
  });

  let closing = false;
  const shutdown = (sig) => {
    if (closing) return;
    closing = true;
    log(`${sig} received, shutting down`);
    server.close(async () => {
      await store.close().catch(() => {});
      process.exit(0);
    });
    setTimeout(() => { process.exit(0); }, 5000).unref();
  };
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
}

main().catch((err) => { log(`fatal: ${err.stack || err}`); process.exit(1); });
