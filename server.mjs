#!/usr/lib/antigravity-manager/resources/standalone/node/node
/**
 * GuruKulaDesam Quota Monitor — Local Account & Gemini Quota Server
 * -----------------------------------------------------------
 * Permanent localhost server on 127.0.0.1:47890 for tracking your
 * currently active account, live Gemini 5-Hour & Weekly quotas
 * (auto-refreshed every 30 minutes), next preferred account
 * recommendation, and 1-click manual switching.
 *
 * Security:
 * - Binds strictly to 127.0.0.1 (never 0.0.0.0).
 * - Never exposes raw OAuth tokens to the UI.
 * - API Proxy / reverse-proxy gateway is intentionally omitted.
 */

import http from 'node:http';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFile, spawn } from 'node:child_process';
import { promisify } from 'node:util';
import { fileURLToPath } from 'node:url';

const execFileAsync = promisify(execFile);
const __dirname = path.dirname(fileURLToPath(import.meta.url));

const PORT = Number(process.env.GKD_MANAGER_PORT || 47890);
const HOST = '127.0.0.1';
const REFRESH_INTERVAL_MS = 30 * 60 * 1000; // 30 minutes

const RUNTIME_NODE = '/usr/lib/antigravity-manager/resources/standalone/node/node';
const RUNTIME_CLI = '/usr/lib/antigravity-manager/resources/standalone/cli/main.cjs';
const CLASSIC_STORAGE_PATH = path.join(os.homedir(), '.config', 'Antigravity', 'app_storage.json');
const CONFIG_DIR = path.join(os.homedir(), '.config', 'GuruKulaDesam-Manager');
const TIERS_FILE = path.join(CONFIG_DIR, 'account-tiers.json');

const TIER_SCALE = {
  ultra: { label: 'Ultra', factor: 1.0, barWidthPct: 100 },
  pro: { label: 'Pro (1/5×)', factor: 0.2, barWidthPct: 20 },
  free: { label: 'Free (1/10×)', factor: 0.1, barWidthPct: 10 },
};

/**
 * Automatically detect Ultra vs Pro vs Free from live Google subscription metadata:
 * - Known 'ultra' -> ultra
 * - Known 'pro'   -> pro
 * - Paid tier ID unrecognized by legacy parser (Google AI Ultra tier ID) -> ultra
 * - Otherwise -> free
 */
function detectPlanTier(quota) {
  const rawTier = String(quota?.subscription_tier || '').toLowerCase();
  const status = quota?.subscription_status || {};
  if (rawTier === 'ultra') return 'ultra';
  if (rawTier === 'pro') return 'pro';
  if (status.source === 'paid-tier-id' && status.observation_status === 'unrecognized') {
    return 'ultra';
  }
  return 'free';
}

function loadManualTierOverrides() {
  try {
    if (fs.existsSync(TIERS_FILE)) {
      return JSON.parse(fs.readFileSync(TIERS_FILE, 'utf-8')) || {};
    }
  } catch {
    // ignore
  }
  return {};
}

function saveAccountTier(email, tier) {
  const tiers = loadManualTierOverrides();
  if (tier === 'auto') {
    delete tiers[email.toLowerCase()];
  } else {
    tiers[email.toLowerCase()] = tier;
  }
  fs.mkdirSync(CONFIG_DIR, { recursive: true });
  fs.writeFileSync(TIERS_FILE, JSON.stringify(tiers, null, 2));
  return tiers;
}

const ALLOWED_ORIGINS = new Set([
  'https://shishyan.github.io',
  `http://127.0.0.1:${PORT}`,
  `http://localhost:${PORT}`,
]);

let activeLogin = {
  state: 'idle',
  authUrl: null,
  email: null,
  error: null,
  child: null,
};

let lastPollAt = Date.now();

function setCors(req, res) {
  const origin = req.headers.origin;
  if (
    origin &&
    (ALLOWED_ORIGINS.has(origin) ||
      origin.startsWith('http://127.0.0.1:') ||
      origin.startsWith('http://localhost:'))
  ) {
    res.setHeader('Access-Control-Allow-Origin', origin);
    res.setHeader('Vary', 'Origin');
  }
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  res.setHeader('Access-Control-Allow-Private-Network', 'true');
}

function sendJson(req, res, status, payload) {
  setCors(req, res);
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(payload));
}

async function readJsonBody(req) {
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  const raw = Buffer.concat(chunks).toString('utf-8').trim();
  return raw ? JSON.parse(raw) : {};
}

async function runCli(args, timeout = 20_000) {
  if (!fs.existsSync(RUNTIME_NODE) || !fs.existsSync(RUNTIME_CLI)) {
    return { ok: false, stdout: '', stderr: 'Local account runtime is not installed.' };
  }
  try {
    const { stdout, stderr } = await execFileAsync(RUNTIME_NODE, [RUNTIME_CLI, ...args], {
      timeout,
    });
    return { ok: true, stdout: stdout.trim(), stderr: stderr.trim() };
  } catch (err) {
    return {
      ok: false,
      stdout: String(err?.stdout || '').trim(),
      stderr: String(err?.stderr || err?.message || '').trim(),
    };
  }
}

async function ensureCoreRunning() {
  const st = await runCli(['service', 'status'], 8_000);
  if (st.ok && st.stdout.includes('running')) return true;
  const started = await runCli(['service', 'start'], 15_000);
  return started.ok;
}

function safeJson(txt, fallback = null) {
  if (!txt) return fallback;
  try {
    return JSON.parse(txt);
  } catch {
    return fallback;
  }
}

/**
 * Detect the currently active email in Antigravity Classic directly from
 * ~/.config/Antigravity/app_storage.json (agy.onboarding.lastLoginUsername).
 */
function detectActiveClassicEmailFromDisk() {
  try {
    if (!fs.existsSync(CLASSIC_STORAGE_PATH)) return '';
    const parsed = JSON.parse(fs.readFileSync(CLASSIC_STORAGE_PATH, 'utf-8'));
    const email = parsed?.['agy.onboarding.lastLoginUsername'];
    if (typeof email === 'string' && email.includes('@')) {
      return email.trim().toLowerCase();
    }
  } catch {
    // ignore unreadable storage
  }
  return '';
}

function extractBucket(buckets, win, factor = 1.0) {
  const b = (Array.isArray(buckets) ? buckets : []).find((x) => x.window === win);
  if (!b) return null;
  const rawPct = Math.round((Number(b.remaining_fraction) || 0) * 1000) / 10;
  const ultraEqPct = Math.round(rawPct * factor * 10) / 10;
  return {
    pct: rawPct,
    ultraEqPct,
    resetTime: b.reset_time || '',
    note: b.description || '',
    observedAt: b.observed_at || null,
  };
}

function parseAccountQuotas(quota, factor = 1.0) {
  const groups = Array.isArray(quota?.quota_groups) ? quota.quota_groups : [];
  const geminiGroup = groups.find((g) => (g.display_name || '').toLowerCase().includes('gemini'));
  const backupGroup = groups.find((g) => g !== geminiGroup);

  const gemini = {
    fiveHour: geminiGroup ? extractBucket(geminiGroup.buckets, '5h', factor) : null,
    weekly: geminiGroup ? extractBucket(geminiGroup.buckets, 'weekly', factor) : null,
  };

  const backup = backupGroup
    ? {
        fiveHour: extractBucket(backupGroup.buckets, '5h', factor * 0.1),
        weekly: extractBucket(backupGroup.buckets, 'weekly', factor * 0.1),
      }
    : null;

  return { gemini, backup };
}

const TIER_PRIORITY = { ultra: 0, pro: 1, free: 2 };
const BURST_SHARE_OF_WEEKLY = 20.0; // 1 full 5h burst ≈ 20% (1/5th) of Weekly tank
const WEEK_MS = 7 * 24 * 60 * 60 * 1000;

function computeCombinedMetrics(account) {
  const wk = Math.max(0, Math.min(100, account.gemini?.weekly?.pct ?? 100));
  const h5 = Math.max(0, Math.min(100, account.gemini?.fiveHour?.pct ?? 100));
  const factor = account.tierScale?.factor ?? 1.0;

  // Ready Right Now = capped by both weekly remaining and 5h tap (20% of weekly)
  const usableNowPct = Math.round(Math.min(wk, (h5 / 100) * BURST_SHARE_OF_WEEKLY) * 10) / 10;
  const savedWeeklyPct = Math.round(Math.max(0, wk - usableNowPct) * 10) / 10;

  // 7-day pace line = % of week remaining until weekly reset
  let weeklyHoursLeft = 168;
  const wkResetIso = account.gemini?.weekly?.resetTime || '';
  if (wkResetIso) {
    const diffMs = new Date(wkResetIso).getTime() - Date.now();
    if (Number.isFinite(diffMs) && diffMs > 0) {
      weeklyHoursLeft = Math.min(168, diffMs / (60 * 60 * 1000));
    }
  }
  const pacePct = Math.round((weeklyHoursLeft / 168) * 1000) / 10;

  // Surplus fuel that will expire soon if unused (e.g. 74.9% left with only 17% of week left)
  const surplusPct = Math.round((wk - pacePct) * 10) / 10;

  let alertState = null;
  if (h5 < 5) alertState = 'tap-closed';
  else if (wk < 25) alertState = 'weekly-low';
  else if (surplusPct >= 25 && weeklyHoursLeft <= 72) alertState = 'use-soon';

  return {
    weeklyPct: wk,
    weeklyEqPct: Math.round(wk * factor * 10) / 10,
    fiveHourPct: h5,
    usableNowPct,
    usableNowEqPct: Math.round(usableNowPct * factor * 10) / 10,
    savedWeeklyPct,
    savedWeeklyEqPct: Math.round(savedWeeklyPct * factor * 10) / 10,
    pacePct,
    weeklyHoursLeft: Math.round(weeklyHoursLeft * 10) / 10,
    surplusPct,
    alertState,
  };
}

function hasUsableGeminiQuota(account) {
  if (account.isForbidden) return false;
  const h5 = account.gemini?.fiveHour?.pct ?? 100;
  const wk = account.gemini?.weekly?.pct ?? 100;
  return h5 >= 10 && wk >= 5;
}

/**
 * Weekly-First score within a tier:
 * - Primary: Weekly remaining % (so we never drain an already low weekly tank)
 * - Smart surplus bonus: accounts with large unused weekly fuel resetting soon get priority so fuel isn't wasted!
 * - Secondary: Ready-now 5h tap %
 */
function weeklyFirstScore(account) {
  if (account.isForbidden) return -1;
  const m = account.combined;
  const expiringBonus = m.surplusPct > 20 && m.weeklyHoursLeft <= 72 ? Math.min(25, m.surplusPct * 0.35) : 0;
  return m.weeklyPct + expiringBonus + m.usableNowPct * 0.25;
}

function compareWithinTier(a, b) {
  const diff = weeklyFirstScore(b) - weeklyFirstScore(a);
  if (Math.abs(diff) > 0.01) return diff;
  return (b.combined?.weeklyPct ?? 0) - (a.combined?.weeklyPct ?? 0);
}

/**
 * Strict tier-first waterfall for Next Preferred switch (Weekly-First inside each tier):
 * 1. Check all non-current Ultra accounts with usable 5h tap & Weekly quota -> pick highest Weekly-first score.
 * 2. Only if all Ultra are used up, check Pro accounts -> pick highest.
 * 3. Only if all Ultra & Pro are used up, check Free accounts -> pick highest.
 */
function pickNextPreferred(accounts) {
  const pool = accounts.filter((a) => !a.isCurrent && !a.isForbidden);
  for (const tier of ['ultra', 'pro', 'free']) {
    const usable = pool.filter((a) => a.planTier === tier && hasUsableGeminiQuota(a));
    if (usable.length > 0) {
      usable.sort(compareWithinTier);
      return usable[0];
    }
  }
  for (const tier of ['ultra', 'pro', 'free']) {
    const anyInTier = pool.filter((a) => a.planTier === tier);
    if (anyInTier.length > 0) {
      anyInTier.sort(compareWithinTier);
      return anyInTier[0];
    }
  }
  return null;
}

async function getAccountsPayload() {
  await ensureCoreRunning();

  const [listRes, curClassicRes, curIdeRes, curAgyRes, statusRes] = await Promise.all([
    runCli(['account', 'list']),
    runCli(['account', 'current', '--target', 'classic']),
    runCli(['account', 'current', '--target', 'ide']),
    runCli(['account', 'current', '--target', 'agy']),
    runCli(['service', 'status']),
  ]);

  const diskClassicEmail = detectActiveClassicEmailFromDisk();
  const cliClassic = safeJson(curClassicRes.stdout, null);
  const cliIde = safeJson(curIdeRes.stdout, null);
  const cliAgy = safeJson(curAgyRes.stdout, null);

  const activeClassicEmail = (cliClassic?.email || diskClassicEmail || '').toLowerCase();
  const activeIdeEmail = (cliIde?.email || '').toLowerCase();
  const activeAgyEmail = (cliAgy?.email || '').toLowerCase();

  const manualOverrides = loadManualTierOverrides();
  const rawList = safeJson(listRes.stdout, []);
  const accounts = (Array.isArray(rawList) ? rawList : []).map((a) => {
    const email = (a.email || '').trim();
    const emailLower = email.toLowerCase();
    const detectedTier = detectPlanTier(a.quota);
    const manualTier = manualOverrides[emailLower];
    const planTier = TIER_SCALE[manualTier] ? manualTier : detectedTier;
    const tierScale = TIER_SCALE[planTier];
    const { gemini, backup } = parseAccountQuotas(a.quota, tierScale.factor);
    const isActiveClassic = Boolean(a.is_active || a.is_active_classic) || (Boolean(activeClassicEmail) && emailLower === activeClassicEmail);
    const isActiveIde = Boolean(a.is_active_ide) || (Boolean(activeIdeEmail) && emailLower === activeIdeEmail);
    const isActiveAgy = Boolean(a.is_active_agy) || (Boolean(activeAgyEmail) && emailLower === activeAgyEmail);

    const acct = {
      id: a.id || email,
      email,
      name: a.name || '',
      avatarUrl: a.avatar_url || '',
      planTier,
      detectedTier,
      tierOverridden: Boolean(manualTier),
      tierScale,
      status: a.status || 'active',
      isForbidden: Boolean(a.quota?.is_forbidden),
      isCurrent: isActiveClassic || isActiveIde || isActiveAgy,
      isActiveClassic,
      isActiveIde,
      isActiveAgy,
      gemini,
      backup,
      checkedAt: a.quota?.subscription_status?.checked_at || null,
      isNextPreferred: false,
      combined: null,
    };
    acct.combined = computeCombinedMetrics(acct);
    return acct;
  });

  // Strict tier-first waterfall: Ultra (usable) -> Pro (usable) -> Free (usable)
  const nextPreferred = pickNextPreferred(accounts);
  const nextPreferredId = nextPreferred?.id || null;

  for (const a of accounts) {
    a.isNextPreferred = Boolean(nextPreferredId && a.id === nextPreferredId);
  }

  // Order: Currently In Use first -> Next Preferred second -> Ultra -> Pro -> Free (highest quota first within each tier)
  accounts.sort((a, b) => {
    if (a.isCurrent !== b.isCurrent) return a.isCurrent ? -1 : 1;
    if (a.isNextPreferred !== b.isNextPreferred) return a.isNextPreferred ? -1 : 1;
    const tDiff = (TIER_PRIORITY[a.planTier] ?? 9) - (TIER_PRIORITY[b.planTier] ?? 9);
    if (tDiff !== 0) return tDiff;
    return compareWithinTier(a, b);
  });

  lastPollAt = Date.now();

  return {
    accounts,
    currentEmail: activeClassicEmail || activeIdeEmail || activeAgyEmail || null,
    nextPreferredEmail: nextPreferred?.email || null,
    current: {
      classic: activeClassicEmail || null,
      ide: activeIdeEmail || null,
      agy: activeAgyEmail || null,
    },
    serviceStatus: statusRes.stdout || statusRes.stderr || 'unknown',
    refreshIntervalMs: REFRESH_INTERVAL_MS,
    checkedAt: new Date(lastPollAt).toISOString(),
    nextRefreshAt: new Date(lastPollAt + REFRESH_INTERVAL_MS).toISOString(),
  };
}

function startGoogleOAuthLogin() {
  return new Promise((resolve) => {
    if (activeLogin.state === 'pending' && activeLogin.authUrl && activeLogin.child) {
      resolve({ ok: true, state: 'pending', authUrl: activeLogin.authUrl });
      return;
    }

    if (activeLogin.child) {
      try {
        activeLogin.child.kill('SIGTERM');
      } catch {
        // ignore
      }
    }

    activeLogin = {
      state: 'pending',
      authUrl: null,
      email: null,
      error: null,
      child: null,
    };

    const child = spawn(RUNTIME_NODE, [RUNTIME_CLI, 'account', 'login'], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    activeLogin.child = child;

    let resolved = false;
    let combined = '';
    const done = (payload) => {
      if (resolved) return;
      resolved = true;
      resolve(payload);
    };

    const timer = setTimeout(() => {
      done({ ok: false, error: 'Timed out waiting for Google OAuth sign-in URL.' });
    }, 15_000);

    const onChunk = (buf) => {
      combined += buf.toString('utf-8');
      const urlMatch = combined.match(/https:\/\/accounts\.google\.com\/[^\s]+/);
      if (urlMatch && !activeLogin.authUrl) {
        activeLogin.authUrl = urlMatch[0];
        clearTimeout(timer);
        done({ ok: true, state: 'pending', authUrl: activeLogin.authUrl });
      }
      const addedMatch = combined.match(/Google account added:\s*(\S+)/i);
      if (addedMatch) {
        activeLogin.state = 'succeeded';
        activeLogin.email = addedMatch[1];
      }
    };

    child.stdout.on('data', onChunk);
    child.stderr.on('data', onChunk);

    child.on('exit', (code) => {
      clearTimeout(timer);
      activeLogin.child = null;
      if (activeLogin.state !== 'succeeded') {
        if (code === 0) {
          activeLogin.state = 'succeeded';
        } else {
          activeLogin.state = 'failed';
          activeLogin.error = combined.includes('login-active')
            ? 'Another sign-in window is already active. Complete it first.'
            : combined.trim().slice(-300) || `Sign-in exited with code ${code}`;
        }
      }
      done({
        ok: activeLogin.state === 'succeeded',
        state: activeLogin.state,
        authUrl: activeLogin.authUrl,
        email: activeLogin.email,
        error: activeLogin.error,
      });
    });
  });
}

const server = http.createServer(async (req, res) => {
  try {
    setCors(req, res);
    if (req.method === 'OPTIONS') {
      res.writeHead(204);
      res.end();
      return;
    }

    const url = new URL(req.url || '/', `http://${HOST}:${PORT}`);
    const pathname = url.pathname;

    if (pathname === '/api/health') {
      return sendJson(req, res, 200, {
        ok: true,
        app: 'GuruKulaDesam Quota Monitor',
        version: '1.1.0',
        host: os.hostname(),
        refreshIntervalMinutes: 30,
        timestamp: new Date().toISOString(),
      });
    }

    if (pathname === '/api/accounts' && req.method === 'GET') {
      return sendJson(req, res, 200, await getAccountsPayload());
    }

    if (pathname === '/api/accounts/login' && req.method === 'POST') {
      const result = await startGoogleOAuthLogin();
      return sendJson(req, res, result.ok ? 200 : 500, result);
    }

    if (pathname === '/api/accounts/login/status' && req.method === 'GET') {
      return sendJson(req, res, 200, {
        state: activeLogin.state,
        authUrl: activeLogin.authUrl,
        email: activeLogin.email,
        error: activeLogin.error,
      });
    }

    if (pathname === '/api/accounts/tier' && req.method === 'POST') {
      const body = await readJsonBody(req);
      const email = String(body.email || '').trim().toLowerCase();
      const tier = ['auto', 'ultra', 'pro', 'free'].includes(body.tier) ? body.tier : 'auto';
      if (!email) return sendJson(req, res, 400, { ok: false, error: 'Missing email' });
      saveAccountTier(email, tier);
      return sendJson(req, res, 200, { ok: true, email, tier });
    }

    if (pathname === '/api/accounts/switch' && req.method === 'POST') {
      return sendJson(req, res, 410, {
        ok: false,
        error: 'Automated kill-and-relaunch switching is disabled to protect your active Antigravity sessions. Switch accounts safely via Antigravity\'s own profile menu.',
      });
    }

    if (pathname === '/icon.svg') {
      const iconPath = path.join(__dirname, 'icon.svg');
      if (fs.existsSync(iconPath)) {
        res.writeHead(200, { 'Content-Type': 'image/svg+xml' });
        res.end(fs.readFileSync(iconPath, 'utf-8'));
        return;
      }
    }

    if (pathname === '/' || pathname === '/index.html') {
      const htmlPath = path.join(__dirname, 'index.html');
      if (fs.existsSync(htmlPath)) {
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        res.end(fs.readFileSync(htmlPath, 'utf-8'));
        return;
      }
    }

    sendJson(req, res, 404, { error: 'Not found' });
  } catch (err) {
    sendJson(req, res, 500, { error: err instanceof Error ? err.message : String(err) });
  }
});

// Keep core healthy and poll every 30 minutes in the background
setInterval(() => {
  getAccountsPayload().catch(() => {});
}, REFRESH_INTERVAL_MS);

server.listen(PORT, HOST, () => {
  console.log(`[GuruKulaDesam Quota Monitor] Listening on http://${HOST}:${PORT}/ (30m auto-refresh active)`);
  ensureCoreRunning().catch(() => {});
});
