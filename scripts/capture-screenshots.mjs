import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { CronGuard, RedisLockAdapter } from '../dist/index.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, '..');
const outDir = path.join(rootDir, 'docs', 'screenshots');
const tmpHtmlDir = path.join(rootDir, '.tmp-screenshots');

const CHROME_PATH = '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';

fs.mkdirSync(outDir, { recursive: true });
fs.mkdirSync(tmpHtmlDir, { recursive: true });

function esc(s) {
  return s.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
}

function captureHtml(name, html, width, height) {
  const htmlFile = path.join(tmpHtmlDir, `${name}.html`);
  const pngFile = path.join(tmpHtmlDir, `${name}.png`);
  const jpgFile = path.join(outDir, `${name}.jpg`);

  fs.writeFileSync(htmlFile, html, 'utf8');

  execFileSync(
    CHROME_PATH,
    [
      '--headless',
      '--disable-gpu',
      '--no-sandbox',
      '--hide-scrollbars',
      `--window-size=${width},${height}`,
      `--screenshot=${pngFile}`,
      `file://${htmlFile}`,
    ],
    { stdio: 'pipe' },
  );

  execFileSync(
    'sips',
    ['-s', 'format', 'jpeg', '-s', 'formatOptions', '92', pngFile, '--out', jpgFile],
    { stdio: 'pipe' },
  );

  const kb = Math.round(fs.statSync(jpgFile).size / 1024);
  console.log(`Captured ${path.relative(rootDir, jpgFile)} (${kb} KB)`);
}

// 1. Multi-worker distributed lock + timeline diagram screenshot
const archHtml = `<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <style>
    * { box-sizing: border-box; }
    body {
      margin: 0; padding: 28px 32px;
      font-family: system-ui, -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
      background: radial-gradient(circle at 15% 10%, #312e81 0%, #090d1a 55%, #020617 100%);
      color: #f8fafc;
    }
    .hero { display: flex; justify-content: space-between; align-items: flex-end; margin-bottom: 18px; padding-bottom: 12px; border-bottom: 1px solid rgba(148,163,184,0.18); }
    .badge { display: inline-block; font-size: 11px; font-weight: 800; letter-spacing: 0.08em; padding: 4px 10px; border-radius: 999px; background: rgba(99,102,241,0.22); color: #a5b4fc; margin-bottom: 6px; }
    h1 { margin: 0 0 4px; font-size: 22px; font-weight: 800; }
    .sub { margin: 0; font-size: 13px; color: #94a3b8; }
    .meta { font-size: 11.5px; font-weight: 600; color: #cbd5e1; background: rgba(30,41,59,0.8); border: 1px solid #334155; padding: 6px 12px; border-radius: 999px; }
    .board { background: #0f172a; border: 1px solid #1e293b; border-radius: 16px; padding: 18px; margin-bottom: 16px; }
    .lane { display: grid; grid-template-columns: 160px 1fr; gap: 14px; align-items: center; padding: 10px 0; border-bottom: 1px solid #1e293b; }
    .lane:last-child { border-bottom: none; }
    .worker { font-size: 13px; font-weight: 700; color: #e2e8f0; }
    .worker small { display: block; font-size: 11px; font-weight: 500; color: #94a3b8; }
    .track { display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; }
    .slot { padding: 9px 11px; border-radius: 10px; font-size: 12px; font-weight: 600; border: 1px solid transparent; }
    .slot-run { background: rgba(16,185,129,0.16); border-color: rgba(16,185,129,0.35); color: #34d399; }
    .slot-renew { background: rgba(56,189,248,0.14); border-color: rgba(56,189,248,0.35); color: #38bdf8; }
    .slot-skip { background: rgba(245,158,11,0.14); border-color: rgba(245,158,11,0.35); color: #fbbf24; }
    .slot-ok { background: rgba(99,102,241,0.18); border-color: rgba(129,140,248,0.4); color: #c7d2fe; }
    .slot-done { background: rgba(148,163,184,0.1); border-color: #334155; color: #cbd5e1; }
    .grid-3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 14px; }
    .feat { background: #0f172a; border: 1px solid #1e293b; border-radius: 14px; padding: 14px 16px; }
    .feat h3 { margin: 0 0 6px; font-size: 14px; color: #f8fafc; }
    .feat p { margin: 0; font-size: 12.2px; color: #94a3b8; line-height: 1.5; }
  </style>
</head>
<body>
  <div class="hero">
    <div>
      <div class="badge">CRON-GUARD-PRO · MULTI-WORKER LOCK ORCHESTRATION</div>
      <h1>Zero Overlapping Runs Across Servers, Pods &amp; Workers</h1>
      <p class="sub">Atomic Redis Lua locks, automatic lease heartbeat, AbortSignal timeouts &amp; retry backoff.</p>
    </div>
    <div class="meta">Zero Dependencies · Redis &amp; Memory Locks</div>
  </div>

  <div class="board">
    <div class="lane">
      <div class="worker">Redis Lock<small>cron-guard:lock:sync</small></div>
      <div class="track">
        <div class="slot slot-ok">SET NX PX 60s<br><small>Owner: pod-1</small></div>
        <div class="slot slot-renew">LUA PEXPIRE<br><small>Heartbeat Renew</small></div>
        <div class="slot slot-renew">LUA PEXPIRE<br><small>Heartbeat Renew</small></div>
        <div class="slot slot-done">LUA DEL<br><small>Released Cleanly</small></div>
      </div>
    </div>
    <div class="lane">
      <div class="worker">Worker #1<small>pod-east-1</small></div>
      <div class="track">
        <div class="slot slot-run">✔ 00:00 Acquired<br><small>Executing Sync...</small></div>
        <div class="slot slot-skip">⏭ 00:01 Tick<br><small>Skipped (Running)</small></div>
        <div class="slot slot-run">✔ Running (75s)<br><small>No Lock Loss</small></div>
        <div class="slot slot-ok">✔ Success (78s)<br><small>Status Recorded</small></div>
      </div>
    </div>
    <div class="lane">
      <div class="worker">Worker #2<small>pod-west-2</small></div>
      <div class="track">
        <div class="slot slot-skip">⏭ 00:00 Held by pod-1<br><small>Skipped Safely</small></div>
        <div class="slot slot-skip">⏭ 00:01 Held by pod-1<br><small>Skipped Safely</small></div>
        <div class="slot slot-done">Idle<br><small>0 Conflicts</small></div>
        <div class="slot slot-run">✔ 00:02 Acquired<br><small>Next Tick Runs</small></div>
      </div>
    </div>
  </div>

  <div class="grid-3">
    <div class="feat">
      <h3>AbortSignal Job Timeout</h3>
      <p>Slow jobs abort cleanly after <code>timeoutMs</code>, throw <code>JobTimeoutError</code>, and immediately release the lock.</p>
    </div>
    <div class="feat">
      <h3>Backoff &amp; Auto-Retry</h3>
      <p>Configurable <code>fixed</code>, <code>linear</code>, or <code>exponential</code> backoff with jitter and custom <code>retryIf</code> predicates.</p>
    </div>
    <div class="feat">
      <h3>Live Execution Telemetry</h3>
      <p>Track <code>running</code> / <code>idle</code> status, duration, skipped ticks, retry counts, and recent history per job.</p>
    </div>
  </div>
</body>
</html>`;

captureHtml('cron-guard-architecture', archHtml, 1140, 620);

// 2. Real status report + TypeScript integration
const guard = new CronGuard({ workerId: 'worker-prod-1' });
await guard.run('sync-orders', async () => ({ synced: 128 }), { timeoutMs: 5000 });
await guard.run(
  'cleanup-temp',
  async () => {
    throw new Error('Disk timeout');
  },
  { retry: { maxRetries: 1, delayMs: 2 } },
);
const snapshotStatuses = await guard.getAllStatuses();

const compactStatuses = snapshotStatuses.map((s) => ({
  jobName: s.jobName,
  status: s.status,
  totalRuns: s.totalRuns,
  successCount: s.successCount,
  errorCount: s.errorCount,
  totalRetries: s.totalRetries,
  lastOutcome: s.lastOutcome,
  lastDurationMs: s.lastDurationMs,
  lastErrorMessage: s.lastErrorMessage,
}));

const codeHtml = `<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <style>
    * { box-sizing: border-box; }
    body {
      margin: 0; padding: 28px 32px;
      font-family: system-ui, -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
      background: radial-gradient(circle at 12% 0%, #eef2ff 0%, #f8fafc 55%, #f1f5f9 100%);
      color: #0f172a;
    }
    .hero { margin-bottom: 16px; padding-bottom: 12px; border-bottom: 1px solid #e2e8f0; }
    .badge { display: inline-block; font-size: 11px; font-weight: 800; letter-spacing: 0.08em; padding: 4px 10px; border-radius: 999px; background: rgba(79,70,229,0.12); color: #4338ca; margin-bottom: 6px; }
    h1 { margin: 0 0 4px; font-size: 22px; font-weight: 800; }
    .sub { margin: 0; font-size: 13px; color: #475569; }
    .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 18px; }
    .card { background: #ffffff; border: 1px solid #e2e8f0; border-radius: 14px; overflow: hidden; box-shadow: 0 8px 24px rgba(15,23,42,0.06); }
    .bar { padding: 10px 14px; background: #f1f5f9; border-bottom: 1px solid #e2e8f0; font-size: 12px; font-weight: 700; color: #334155; }
    pre { margin: 0; padding: 14px 16px; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 11.8px; line-height: 1.52; background: #0f172a; color: #e2e8f0; white-space: pre-wrap; }
  </style>
</head>
<body>
  <div class="hero">
    <div class="badge">TYPESCRIPT SDK · NODE-CRON · REDIS · STATUS METRICS</div>
    <h1>Drop-In Protection for Any Cron Scheduler</h1>
    <p class="sub">Wrap node-cron, cron, NestJS @Cron, or cluster workers with 4 lines of TypeScript.</p>
  </div>
  <div class="grid">
    <div class="card">
      <div class="bar">Distributed Guard Setup (ioredis + node-cron)</div>
      <pre>import Redis from 'ioredis';
import cron from 'node-cron';
import { CronGuard, RedisLockAdapter } from 'cron-guard-pro';

const guard = new CronGuard({
  lockAdapter: new RedisLockAdapter(new Redis()),
  timeoutMs: 45_000,
  retry: { maxRetries: 2, backoff: 'exponential' },
});

cron.schedule('* * * * *', guard.wrap('sync-orders', async ({ signal }) => {
  await syncOrdersFromErp({ signal });
}));</pre>
    </div>
    <div class="card">
      <div class="bar">Live Runtime Output: guard.getAllStatuses()</div>
      <pre>${esc(JSON.stringify(compactStatuses, null, 2))}</pre>
    </div>
  </div>
</body>
</html>`;

captureHtml('cron-guard-code-and-status', codeHtml, 1140, 720);
fs.rmSync(tmpHtmlDir, { recursive: true, force: true });
