#!/usr/lib/antigravity-manager/resources/standalone/node/node
/**
 * GuruKulaDesam Quota Monitor — Unified Pool & Forecast Server
 * ------------------------------------------------------------
 * - Treats all connected Ultra / Pro / Free accounts as one unified
 *   Ultra-equivalent quota pool.
 * - Tracks 30-minute snapshots in ~/.config/GuruKulaDesam-Manager/quota-history.json
 *   to compute the real 24-hour consumption rate (+10% safety buffer).
 * - Runs a 7-day hour-by-hour simulation (including exact weekly reset dates)
 *   to answer simply: "At this rate, will I cover this week with zero hold?"
 * - Computes the optimal switching path (use expiring Ultra fuel first -> Ultra -> Pro).
 * - Read-only against Antigravity clients (never kills or relaunches running apps).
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
const REFRESH_INTERVAL_MS = 2 * 60 * 1000; // 2-minute live UI auto-refresh
const ACTIVE_WATCH_INTERVAL_MS = 2 * 60 * 1000; // 2-minute live Google poll of active account
const FULL_WATCH_INTERVAL_MS = 5 * 60 * 1000; // 5-minute full 6-account Google sync
const LOW_5H_ULTRA_PCT = 15;
const CRIT_5H_ULTRA_PCT = 5;
const LOW_5H_PRO_PCT = 25;
const CRIT_5H_PRO_PCT = 10;
const ICON_PATH = path.join(__dirname, 'icon.svg');
const BURST_SHARE_OF_WEEKLY = 20.0; // 1 full 5h burst = 1/5th (20%) of weekly tank
const BUFFER_MULTIPLIER = 1.10; // +10% safety margin on consumption rate

const RUNTIME_NODE = '/usr/lib/antigravity-manager/resources/standalone/node/node';
const RUNTIME_CLI = '/usr/lib/antigravity-manager/resources/standalone/cli/main.cjs';
const CORE_SOCKET_PATH = path.join(os.homedir(), '.antigravity-agent', 'runtime', 'core-v1.sock');
const LIVE_REFRESH_TTL_MS = 5 * 60 * 1000; // Pull fresh live Google quota at least every 5 min
const CLASSIC_STORAGE_PATH = path.join(os.homedir(), '.config', 'Antigravity', 'app_storage.json');
const CONFIG_DIR = path.join(os.homedir(), '.config', 'GuruKulaDesam-Manager');
const TIERS_FILE = path.join(CONFIG_DIR, 'account-tiers.json');
const HISTORY_FILE = path.join(CONFIG_DIR, 'quota-history.json');

const UNITS_PER_ULTRA = 1000; // 1,000 token units = 100% of 1 Ultra weekly quota
const TIER_SCALE = {
  ultra: { label: 'Ultra (1,000 u)', factor: 1.0, capUnits: 1000, barWidthPct: 100 },
  pro: { label: 'Pro (200 u)', factor: 0.2, capUnits: 200, barWidthPct: 20 },
  free: { label: 'Free (100 u)', factor: 0.1, capUnits: 100, barWidthPct: 10 },
};
const TIER_PRIORITY = { ultra: 0, pro: 1, free: 2 };

const ALLOWED_ORIGINS = new Set([
  'https://shishyan.github.io',
  `http://127.0.0.1:${PORT}`,
  `http://localhost:${PORT}`,
]);

let activeLogin = { state: 'idle', authUrl: null, email: null, error: null, child: null };
let lastPollAt = Date.now();
const sentAlerts = new Set();
const prevTapClosedEmails = new Set();

function sendDesktopNotification(title, body, urgency = 'normal') {
  const args = [
    '--app-name=GuruKulaDesam Quota Monitor',
    `--urgency=${urgency}`,
    '-t',
    urgency === 'critical' ? '15000' : '10000',
  ];
  if (fs.existsSync(ICON_PATH)) args.push('-i', ICON_PATH);
  args.push(title, body);
  execFile('notify-send', args, { timeout: 5000 }, () => {});
}

function evaluateEarlyWarnings(accounts, nextPreferredEmail) {
  const current = accounts.find((a) => a.isCurrent);
  const nextAcct = accounts.find((a) => a.email === nextPreferredEmail);
  const nextHint = nextAcct
    ? `Switch next to ${nextAcct.email} (${Math.round(nextAcct.combined.fiveHourPct)}% 5h / ${nextAcct.combined.weeklyUnits} u).`
    : 'Check GuruKulaDesam Quota Monitor for your next account.';

  if (current) {
    const h5 = current.combined.fiveHourPct;
    const wk = current.combined.weeklyPct;
    const isProOrFree = current.planTier !== 'ultra';
    const lowThresh = isProOrFree ? LOW_5H_PRO_PCT : LOW_5H_ULTRA_PCT;
    const critThresh = isProOrFree ? CRIT_5H_PRO_PCT : CRIT_5H_ULTRA_PCT;
    const winKey = current.combined.h5ResetIso || new Date().toISOString().slice(0, 13);

    if (h5 <= critThresh || wk <= 5) {
      const k = `crit:${current.email}:${winKey}`;
      if (!sentAlerts.has(k)) {
        sentAlerts.add(k);
        sendDesktopNotification(
          'Quota Almost Empty — Switch Now',
          `${current.email} is at ${Math.round(h5)}% (5h) / ${current.combined.weeklyUnits} u weekly. ${nextHint}`,
          'critical',
        );
      }
    } else if (h5 <= lowThresh) {
      const k = `low:${current.email}:${winKey}`;
      if (!sentAlerts.has(k)) {
        sentAlerts.add(k);
        sendDesktopNotification(
          `5-Hour Quota Below ${lowThresh}% — Plan Switch`,
          `${current.email} has ${Math.round(h5)}% left in its 5h window. ${nextHint}`,
          'normal',
        );
      }
    }

    // Immediate alert when user is on Pro/Free while an Ultra account is wide open!
    if (isProOrFree) {
      const openUltra = accounts.find(
        (a) => a.planTier === 'ultra' && !a.isCurrent && a.combined.fiveHourPct >= 20 && a.combined.weeklyPct >= 10,
      );
      if (openUltra) {
        const halfHourKey = Math.floor(Date.now() / (30 * 60_000));
        const k = `pro-to-ultra:${openUltra.email}:${halfHourKey}`;
        if (!sentAlerts.has(k)) {
          sentAlerts.add(k);
          sendDesktopNotification(
            'Ultra Account Open — Switch Off Pro',
            `${openUltra.email} (Ultra) is open (${Math.round(openUltra.combined.fiveHourPct)}% 5h / ${openUltra.combined.weeklyUnits} u). Switch off ${current.email} now.`,
            'normal',
          );
        }
      }
    }
  }

  // Immediate alert the moment any previously locked Ultra account reopens its 5h tap
  for (const a of accounts) {
    if (a.planTier !== 'ultra') continue;
    const isClosed = a.combined.fiveHourPct < 5 && a.combined.weeklyPct >= 10;
    const isNowOpen = a.combined.fiveHourPct >= 20 && a.combined.weeklyPct >= 10;
    if (isClosed) {
      prevTapClosedEmails.add(a.email);
    } else if (isNowOpen && prevTapClosedEmails.has(a.email)) {
      prevTapClosedEmails.delete(a.email);
      sendDesktopNotification(
        'Ultra 5-Hour Window Reopened',
        `${a.email} just reopened (${Math.round(a.combined.fiveHourPct)}% 5h / ${a.combined.weeklyUnits} u weekly).`,
        'normal',
      );
    }
  }

  // Once-per-day expiring surplus nudge: Ultra account with >=40% weekly expiring in <=24h and not currently active
  const todayKey = new Date().toISOString().slice(0, 10);
  for (const a of accounts) {
    if (a.planTier === 'ultra' && !a.isCurrent && a.combined.weeklyPct >= 40 && a.combined.weeklyHoursLeft <= 24) {
      const k = `exp:${a.email}:${todayKey}`;
      if (!sentAlerts.has(k)) {
        sentAlerts.add(k);
        sendDesktopNotification(
          'Ultra Quota Expiring Within 24h',
          `${a.email} still has ${a.combined.weeklyUnits} u resetting soon — switch to it so it isn't wasted.`,
          'normal',
        );
      }
    }
  }
}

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
    const { stdout, stderr } = await execFileAsync(RUNTIME_NODE, [RUNTIME_CLI, ...args], { timeout });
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

function callCoreRpc(route, jsonBody, timeoutMs = 25_000) {
  return new Promise((resolve, reject) => {
    if (!fs.existsSync(CORE_SOCKET_PATH)) {
      reject(new Error('Core runtime socket not available'));
      return;
    }
    const payload = JSON.stringify({ json: jsonBody });
    const req = http.request(
      {
        socketPath: CORE_SOCKET_PATH,
        path: `/rpc/${route}`,
        method: 'POST',
        timeout: timeoutMs,
        headers: {
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(payload),
        },
      },
      (res) => {
        let data = '';
        res.on('data', (c) => { data += c; });
        res.on('end', () => {
          if (res.statusCode && res.statusCode >= 200 && res.statusCode < 300) {
            try {
              const parsed = JSON.parse(data);
              resolve(parsed?.json ?? parsed);
            } catch (e) {
              reject(e);
            }
          } else {
            reject(new Error(`Core RPC ${route} HTTP ${res.statusCode}: ${data.slice(0, 160)}`));
          }
        });
      },
    );
    req.on('timeout', () => { req.destroy(new Error(`Core RPC ${route} timed out`)); });
    req.on('error', reject);
    req.end(payload);
  });
}

let lastLiveRefreshAt = 0;
let lastActiveRefreshAt = 0;
let liveRefreshInFlight = null;

async function refreshActiveAccountLive() {
  if (liveRefreshInFlight) return false;
  try {
    await ensureCoreRunning();
    const views = await callCoreRpc('accountViews', undefined, 8_000);
    if (!Array.isArray(views) || views.length === 0) return false;
    const activeEmail = detectActiveClassicEmailFromDisk();
    const now = Date.now();
    // Refresh the active account + any locked account whose 5h reset time has just passed!
    const toRefresh = views.filter((v) => {
      if (activeEmail && String(v.email || '').toLowerCase() === activeEmail) return true;
      const g = (v.quota?.quota_groups || [])[0];
      const h5 = g?.buckets?.find((b) => b.window === '5h');
      if (h5 && Number(h5.remaining_fraction) < 0.05 && h5.reset_time) {
        const rst = new Date(h5.reset_time).getTime();
        if (Number.isFinite(rst) && rst <= now + 60_000) return true;
      }
      return false;
    });
    if (toRefresh.length === 0) return false;
    await Promise.allSettled(
      toRefresh.map((v) => callCoreRpc('accountRefreshQuota', { accountId: v.id }, 20_000)),
    );
    lastActiveRefreshAt = Date.now();
    return true;
  } catch (err) {
    console.warn('[gkd-manager] Active account refresh warning:', err?.message || err);
    return false;
  }
}

async function refreshAllAccountsLive(force = false) {
  const now = Date.now();
  if (!force && now - lastLiveRefreshAt < LIVE_REFRESH_TTL_MS) return false;
  if (liveRefreshInFlight) return liveRefreshInFlight;

  liveRefreshInFlight = (async () => {
    try {
      await ensureCoreRunning();
      const views = await callCoreRpc('accountViews', undefined, 10_000);
      if (!Array.isArray(views) || views.length === 0) return false;
      // Refresh in parallel batches of 3 so all 6 accounts pull live Google quota in ~10s
      const CONCURRENCY = 3;
      for (let i = 0; i < views.length; i += CONCURRENCY) {
        const batch = views.slice(i, i + CONCURRENCY);
        await Promise.allSettled(
          batch.map((v) => callCoreRpc('accountRefreshQuota', { accountId: v.id }, 25_000)),
        );
      }
      lastLiveRefreshAt = Date.now();
      return true;
    } catch (err) {
      console.warn('[gkd-manager] Live quota refresh warning:', err?.message || err);
      return false;
    } finally {
      liveRefreshInFlight = null;
    }
  })();

  return liveRefreshInFlight;
}

function safeJson(txt, fallback = null) {
  if (!txt) return fallback;
  try {
    return JSON.parse(txt);
  } catch {
    return fallback;
  }
}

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
    if (fs.existsSync(TIERS_FILE)) return JSON.parse(fs.readFileSync(TIERS_FILE, 'utf-8')) || {};
  } catch {}
  return {};
}

function saveAccountTier(email, tier) {
  const tiers = loadManualTierOverrides();
  if (tier === 'auto') delete tiers[email.toLowerCase()];
  else tiers[email.toLowerCase()] = tier;
  fs.mkdirSync(CONFIG_DIR, { recursive: true });
  fs.writeFileSync(TIERS_FILE, JSON.stringify(tiers, null, 2));
}

function detectActiveClassicEmailFromDisk() {
  try {
    if (!fs.existsSync(CLASSIC_STORAGE_PATH)) return '';
    const parsed = JSON.parse(fs.readFileSync(CLASSIC_STORAGE_PATH, 'utf-8'));
    const email = parsed?.['agy.onboarding.lastLoginUsername'];
    if (typeof email === 'string' && email.includes('@')) return email.trim().toLowerCase();
  } catch {}
  return '';
}

function extractBucket(buckets, win, factor = 1.0) {
  const b = (Array.isArray(buckets) ? buckets : []).find((x) => x.window === win);
  if (!b) return null;
  const rawPct = Math.round((Number(b.remaining_fraction) || 0) * 1000) / 10;
  return {
    pct: rawPct,
    ultraEqPct: Math.round(rawPct * factor * 10) / 10,
    resetTime: b.reset_time || '',
    note: b.description || '',
  };
}

function parseAccountQuotas(quota, factor = 1.0) {
  const groups = Array.isArray(quota?.quota_groups) ? quota.quota_groups : [];
  const geminiGroup = groups.find((g) => (g.display_name || '').toLowerCase().includes('gemini'));
  const backupGroup = groups.find((g) => g !== geminiGroup);
  return {
    gemini: {
      fiveHour: geminiGroup ? extractBucket(geminiGroup.buckets, '5h', factor) : null,
      weekly: geminiGroup ? extractBucket(geminiGroup.buckets, 'weekly', factor) : null,
    },
    backup: backupGroup
      ? {
          fiveHour: extractBucket(backupGroup.buckets, '5h', factor * 0.1),
          weekly: extractBucket(backupGroup.buckets, 'weekly', factor * 0.1),
        }
      : null,
  };
}

function computeCombinedMetrics(account) {
  const wk = Math.max(0, Math.min(100, account.gemini?.weekly?.pct ?? 100));
  const h5 = Math.max(0, Math.min(100, account.gemini?.fiveHour?.pct ?? 100));
  const factor = account.tierScale?.factor ?? 1.0;

  // Blue segment = 5-hour quota usable right now (max 20% of account's weekly tank)
  const blueNowPct = Math.round(Math.min(wk, (h5 / 100) * BURST_SHARE_OF_WEEKLY) * 10) / 10;
  // Green segment = Remaining weekly quota minus the 5-hour blue portion
  const greenReservePct = Math.round(Math.max(0, wk - blueNowPct) * 10) / 10;

  const wkResetIso = account.gemini?.weekly?.resetTime || '';
  const h5ResetIso = account.gemini?.fiveHour?.resetTime || '';
  let weeklyHoursLeft = 168;
  let resetTs = null;
  if (wkResetIso) {
    const t = new Date(wkResetIso).getTime();
    if (Number.isFinite(t)) {
      resetTs = t;
      const diffH = (t - Date.now()) / 3_600_000;
      if (diffH > 0) weeklyHoursLeft = Math.min(168, diffH);
    }
  }
  const pacePct = Math.round((weeklyHoursLeft / 168) * 1000) / 10;
  const surplusPct = Math.round((wk - pacePct) * 10) / 10;

  let alertState = null;
  if (wk < 2) alertState = 'weekly-empty';
  else if (h5 < 5) alertState = 'tap-closed';
  else if (wk < 25) alertState = 'weekly-low';
  else if (surplusPct >= 25 && weeklyHoursLeft <= 72) alertState = 'use-soon';

  const capUnits = Math.round(factor * UNITS_PER_ULTRA);
  const weeklyUnits = Math.round((wk / 100) * capUnits);
  const blueNowUnits = Math.round((blueNowPct / 100) * capUnits);
  const greenReserveUnits = Math.max(0, weeklyUnits - blueNowUnits);

  return {
    weeklyPct: wk,
    weeklyEqPct: Math.round(wk * factor * 10) / 10,
    capUnits,
    weeklyUnits,
    fiveHourPct: h5,
    blueNowPct,
    blueNowEqPct: Math.round(blueNowPct * factor * 10) / 10,
    blueNowUnits,
    greenReservePct,
    greenReserveEqPct: Math.round(greenReservePct * factor * 10) / 10,
    greenReserveUnits,
    pacePct,
    weeklyHoursLeft: Math.round(weeklyHoursLeft * 10) / 10,
    resetTs,
    wkResetIso,
    h5ResetIso,
    surplusPct,
    alertState,
  };
}

// ------------------------------------------------------------------
// 24-Hour Consumption Ledger + Unified Pool 7-Day Forecast
// ------------------------------------------------------------------
function loadHistory() {
  try {
    if (fs.existsSync(HISTORY_FILE)) {
      const data = JSON.parse(fs.readFileSync(HISTORY_FILE, 'utf-8'));
      if (Array.isArray(data)) return data;
    }
  } catch {}
  return [];
}

function recordHistorySnapshot(accounts) {
  const now = Date.now();
  const hist = loadHistory().filter((entry) => now - entry.ts <= 8 * 24 * 3_600_000);
  const last = hist[hist.length - 1];
  // Record at most once every 10 minutes unless quotas actually changed
  const snap = {};
  for (const a of accounts) {
    snap[a.email.toLowerCase()] = {
      wkEq: a.combined.weeklyEqPct,
      h5Eq: a.combined.blueNowEqPct,
    };
  }
  const changed = !last || JSON.stringify(last.accounts) !== JSON.stringify(snap);
  if (changed || !last || now - last.ts >= 15 * 60_000) {
    hist.push({ ts: now, accounts: snap });
    try {
      fs.mkdirSync(CONFIG_DIR, { recursive: true });
      fs.writeFileSync(HISTORY_FILE, JSON.stringify(hist.slice(-500)));
    } catch {}
  }
  return hist;
}

/**
 * Compute last 24h consumption rate in Ultra-eq % per day:
 * 1. Primary: real negative quota deltas observed in quota-history.json over the last 24h
 *    (when at least 2 hours of history exist and non-zero burn was observed).
 * 2. Fallback (first day): sum of each account's observed weekly burn rate
 *    (used_ultra_eq / days_elapsed_in_cycle).
 */
function calculateDailyBurnRate(accounts, history) {
  const now = Date.now();
  const cutoff24h = now - 24 * 3_600_000;
  const recent = history.filter((h) => h.ts >= cutoff24h);

  // Unified-pool weekly baseline: total units consumed across ALL accounts divided by
  // the actual rolling window span (max elapsed days across active cycles, 1..7 days).
  // Never sum per-account (used_i / elapsed_i) — that double-counts days across accounts!
  let totalUsedEq = 0;
  let maxElapsedDays = 0;
  for (const a of accounts) {
    const factor = a.tierScale?.factor ?? 1.0;
    const usedEq = Math.max(0, (100 - a.combined.weeklyPct) * factor);
    if (usedEq <= 0.1) continue;
    totalUsedEq += usedEq;
    const elapsedDays = Math.max(0.1, 7 - a.combined.weeklyHoursLeft / 24);
    if (elapsedDays > maxElapsedDays) maxElapsedDays = elapsedDays;
  }
  const spanDays = Math.max(1.0, Math.min(7.0, maxElapsedDays || 1.0));
  const weeklyObservedDaily = Math.max(10, totalUsedEq / spanDays);

  // Switch to 24h-live-tracking once we have >= 12 hours of clean live-polled history
  if (recent.length >= 4) {
    const spanHours = (recent[recent.length - 1].ts - recent[0].ts) / 3_600_000;
    if (spanHours >= 12.0) {
      let totalBurnEq = 0;
      for (let i = 1; i < recent.length; i++) {
        const prev = recent[i - 1].accounts || {};
        const curr = recent[i].accounts || {};
        for (const [email, val] of Object.entries(curr)) {
          if (prev[email] && typeof prev[email].wkEq === 'number' && typeof val.wkEq === 'number') {
            const drop = prev[email].wkEq - val.wkEq;
            // Only count normal downward consumption; ignore weekly resets & stale-cache jumps
            if (drop > 0 && drop < 35) totalBurnEq += drop;
          }
        }
      }
      if (totalBurnEq > 1.0) {
        const perDay = (totalBurnEq / spanHours) * 24;
        return {
          rawDailyBurnEq: Math.round(perDay * 10) / 10,
          source: '24h-live-tracking',
          spanHours: Math.round(spanHours * 10) / 10,
        };
      }
    }
  }

  return {
    rawDailyBurnEq: Math.round(weeklyObservedDaily * 10) / 10,
    source: 'weekly-cycle-observed',
    spanHours: null,
  };
}

/**
 * Optimal switching order:
 * 1. Ultra accounts with open 5h tap: prioritize accounts with expiring fuel soonest (<=72h & surplus)
 *    and highest usable weekly fuel, so zero weekly quota expires unused!
 * 2. Ultra accounts whose 5h tap is currently locked (will reopen soon) ordered by weekly fuel.
 * 3. Pro accounts (only after Ultra pool is exhausted).
 * 4. Free accounts last.
 */
function buildOptimalPath(accounts) {
  const activePool = accounts.filter((a) => !a.isForbidden);
  const scored = [...activePool].sort((a, b) => {
    // 1. Usable RIGHT NOW (both 5h tap and weekly tank open) ALWAYS beats locked/empty accounts!
    const aOpen = a.combined.fiveHourPct >= 5 && a.combined.weeklyPct >= 5;
    const bOpen = b.combined.fiveHourPct >= 5 && b.combined.weeklyPct >= 5;
    if (aOpen !== bOpen) return aOpen ? -1 : 1;

    // 2. Within open accounts (or within locked accounts): Ultra first -> Pro -> Free
    const tDiff = (TIER_PRIORITY[a.planTier] ?? 9) - (TIER_PRIORITY[b.planTier] ?? 9);
    if (tDiff !== 0) return tDiff;

    // 3. Within open accounts of the same tier: use expiring surplus first!
    const aExpiring = a.combined.weeklyHoursLeft <= 72 && a.combined.weeklyPct >= 25;
    const bExpiring = b.combined.weeklyHoursLeft <= 72 && b.combined.weeklyPct >= 25;
    if (aExpiring !== bExpiring) return aExpiring ? -1 : 1;
    if (aExpiring && bExpiring) return a.combined.weeklyHoursLeft - b.combined.weeklyHoursLeft;

    // 4. Otherwise highest weekly remaining first
    return b.combined.weeklyPct - a.combined.weeklyPct;
  });

  return scored.map((a, idx) => {
    let reason = '';
    if (a.combined.alertState === 'weekly-empty') reason = 'Weekly quota empty until refill';
    else if (a.combined.alertState === 'tap-closed') reason = '5h tap cooling down';
    else if (a.planTier !== 'ultra') reason = 'Open Pro reserve (ready now)';
    else if (a.combined.weeklyHoursLeft <= 72 && a.combined.weeklyPct >= 25) reason = 'Expires soonest — use first';
    else if (a.combined.weeklyPct < 25) reason = 'Save for last Ultra stretch';
    else reason = 'Healthy Ultra tank';
    return {
      step: idx + 1,
      email: a.email,
      shortName: a.email.split('@')[0],
      planTier: a.planTier,
      weeklyPct: a.combined.weeklyPct,
      weeklyEqPct: a.combined.weeklyEqPct,
      resetIso: a.combined.wkResetIso,
      h5ResetIso: a.combined.h5ResetIso,
      isCurrent: a.isCurrent,
      tapClosed: a.combined.alertState === 'tap-closed',
      reason,
    };
  });
}

/**
 * Simulate the unified pool over 30 days (month/quarter sustainability) with REAL
 * 5-hour tap cooldowns + weekly resets + interleaved account rotation:
 *  - First 72h at 30-min resolution -> produces real interleaved 5h/weekly switch shifts!
 *  - Hours 72..720 (30 days) at 1h resolution -> long-horizon monthly/quarterly verdict!
 *  - Computes GREEN / AMBER / RED sustainability status comparing burn rate vs pooled weekly salary.
 */
function simulateUnifiedPool(accounts, dailyBurnInfo) {
  const now = Date.now();
  const HOUR_MS = 3_600_000;
  const WEEK_MS = 7 * 24 * HOUR_MS;

  const activeAccounts = accounts.filter((a) => !a.isForbidden);
  const maxPoolEq = Math.round(activeAccounts.reduce((s, a) => s + (a.tierScale?.factor ?? 1) * 100, 0) * 10) / 10;
  const currentPoolEq = Math.round(activeAccounts.reduce((s, a) => s + a.combined.weeklyEqPct, 0) * 10) / 10;
  const readyNowEq = Math.round(activeAccounts.reduce((s, a) => s + a.combined.blueNowEqPct, 0) * 10) / 10;
  const poolPct = maxPoolEq > 0 ? Math.round((currentPoolEq / maxPoolEq) * 100) : 0;

  const rawRate = dailyBurnInfo.rawDailyBurnEq;
  const bufferedDailyBurnEq = Math.round(rawRate * BUFFER_MULTIPLIER * 10) / 10;
  const hourlyBurnEq = bufferedDailyBurnEq / 24;

  // Long-horizon "family finance" income vs spend rate
  const dailyIncomeEq = maxPoolEq / 7; // 100% of pooled weekly salaries / 7 days
  const dailyIncomePoolPct = Math.round((100 / 7) * 10) / 10; // 14.3% / day
  const dailyBurnPoolPct = maxPoolEq > 0 ? Math.round((bufferedDailyBurnEq / maxPoolEq) * 1000) / 10 : 0;
  const sustainabilityRatioPct = dailyIncomeEq > 0 ? Math.round((bufferedDailyBurnEq / dailyIncomeEq) * 100) : 0;

  // 1. Current pool expiry (ignoring future salary refills)
  const hoursCurrentLasts = hourlyBurnEq > 0 ? currentPoolEq / hourlyBurnEq : 999;
  const currentPoolExpiresIso = new Date(now + Math.min(30 * 24, hoursCurrentLasts) * HOUR_MS).toISOString();

  // 2. True Non-Overlapping Sequential Forecast Simulator over 30 days (720h)
  // Principles:
  //  - Strictly ONE account active at any timestamp t (zero parallel overlap).
  //  - Finish the currently In-Use account's open 5h window first (the ONE Blue block at NOW).
  //  - Zero-Waste Deadline Guard: protect any account with expiring quota that cannot wait.
  //  - Anti-Trap Pro Interleaving: weave Pro 5h windows in between Ultra windows BEFORE Ultras empty,
  //    so Pro accounts never get stranded alone in 4h cooldown checkerboard holds!
  //  - True Sequential Rotation: once an account finishes one 5h window (~20% Ultra / ~4% Pro),
  //    rotate cleanly to the next available account (including newly refilled accounts like shishyan on Dec 31!).
  const simAccounts = activeAccounts.map((a) => {
    const capEq = (a.tierScale?.factor ?? 1) * 100;
    const h5CapEq = capEq * (BURST_SHARE_OF_WEEKLY / 100);
    const h5TsRaw = a.combined.h5ResetIso ? new Date(a.combined.h5ResetIso).getTime() : NaN;
    return {
      email: a.email,
      shortName: a.email.split('@')[0],
      tier: a.planTier,
      isInitialCurrent: Boolean(a.isCurrent),
      capEq,
      h5CapEq,
      wkRemEq: a.combined.weeklyEqPct,
      h5RemEq: Math.min(a.combined.weeklyEqPct, a.combined.blueNowEqPct),
      wkResetTs: a.combined.resetTs || now + WEEK_MS,
      h5ResetTs: Number.isFinite(h5TsRaw) && h5TsRaw > now ? h5TsRaw : null,
      lastUsedEndTs: 0,
      curBurstUsedEq: 0,
    };
  });

  let firstHoldIso = null;
  let firstHoldType = null;
  let holdHours7d = 0;
  let holdHours30d = 0;
  let minPoolDuringWeek = currentPoolEq;
  let resetsCount = 0;
  let activeSimEmail = simAccounts.find((s) => s.isInitialCurrent)?.email || null;

  let initialBlueFinished = false;
  const rawCalSlices = []; // Non-overlapping 11-day (264h) forecast blocks

  // Step schedule: 0.5h for first 264h (11 days for calendar), then 1.0h up to 720h (30 days)
  let elapsedH = 0;
  while (elapsedH < 720) {
    const dtH = elapsedH < 264 ? 0.5 : 1.0;
    const tStart = now + elapsedH * HOUR_MS;
    const tEnd = now + (elapsedH + dtH) * HOUR_MS;

    // Apply weekly quota refills & 5-hour tap cooldown unlocks
    for (const sa of simAccounts) {
      if (sa.wkResetTs <= tStart) {
        sa.wkRemEq = sa.capEq;
        sa.h5RemEq = sa.h5CapEq;
        sa.h5ResetTs = null;
        sa.curBurstUsedEq = 0;
        sa.wkResetTs += WEEK_MS;
        if (elapsedH < 168) resetsCount += 1;
      }
      if (sa.h5ResetTs !== null && sa.h5ResetTs <= tStart) {
        sa.h5RemEq = Math.min(sa.wkRemEq, sa.h5CapEq);
        sa.h5ResetTs = null;
        sa.curBurstUsedEq = 0;
      }
    }

    const curInitObj = simAccounts.find((s) => s.isInitialCurrent);
    if (!curInitObj || elapsedH >= 5.0 || Math.min(curInitObj.wkRemEq, curInitObj.h5RemEq) <= 0.1) {
      initialBlueFinished = true;
    }

    const totalNeed = hourlyBurnEq * dtH;
    let need = totalNeed;
    let cursorTs = tStart;
    let safety = 0;

    while (need > 0.05 && safety < 8) {
      safety += 1;
      const availList = simAccounts.filter((sa) => Math.min(sa.wkRemEq, sa.h5RemEq) > 0.05);
      if (availList.length === 0) break;

      // Anti-Trap Pro Interleaving: if Pro windows left >= Ultra windows left, weave Pro shifts
      // in between Ultra shifts BEFORE Ultras hit 0% so Pro never gets trapped in 4h cooldown loops!
      const ultraWkRem = simAccounts.filter((s) => s.tier === 'ultra').reduce((sum, s) => sum + s.wkRemEq, 0);
      const ultraWindowsLeft = ultraWkRem / 20;
      const maxProWindowsLeft = Math.max(
        0,
        ...simAccounts.filter((s) => s.tier !== 'ultra').map((s) => Math.ceil(s.wkRemEq / Math.max(1, s.h5CapEq))),
      );
      const shouldInterleavePro = maxProWindowsLeft > 0 && ultraWindowsLeft <= maxProWindowsLeft + 2.0;

      // Finish an in-progress 5h burst before rotating to the next account
      const activeObj = availList.find((s) => s.email === activeSimEmail);
      const activeMidBurst = Boolean(
        activeObj && activeObj.curBurstUsedEq > 0.05 && Math.min(activeObj.wkRemEq, activeObj.h5RemEq) > 0.2,
      );

      availList.sort((a, b) => {
        // 1. Finish currently In-Use account's open 5h tap first (the single BLUE block at NOW)
        if (!initialBlueFinished) {
          if (a.isInitialCurrent !== b.isInitialCurrent) return a.isInitialCurrent ? -1 : 1;
        }

        // 2. Finish any in-progress 5h burst before switching (clean non-fragmented shifts)
        if (activeMidBurst) {
          const aMid = a.email === activeSimEmail;
          const bMid = b.email === activeSimEmail;
          if (aMid !== bMid) return aMid ? -1 : 1;
        }

        // 3. Zero-Waste Deadline Guard: protect any account with expiring surplus (<= 48h to reset & >= 15% left)
        const aHrs = (a.wkResetTs - cursorTs) / HOUR_MS;
        const bHrs = (b.wkResetTs - cursorTs) / HOUR_MS;
        const aMustDrain = a.tier === 'ultra' && aHrs <= 48 && a.wkRemEq / a.capEq >= 0.15;
        const bMustDrain = b.tier === 'ultra' && bHrs <= 48 && b.wkRemEq / b.capEq >= 0.15;
        if (aMustDrain !== bMustDrain) return aMustDrain ? -1 : 1;
        if (aMustDrain && bMustDrain) return aHrs - bHrs;

        // 4. Anti-Trap Pro Interleaving: weave 1 Pro shift right after an Ultra shift when approaching end of Ultras
        if (shouldInterleavePro && activeSimEmail) {
          const prevWasPro = simAccounts.find((s) => s.email === activeSimEmail)?.tier !== 'ultra';
          if (!prevWasPro) {
            const aPro = a.tier !== 'ultra';
            const bPro = b.tier !== 'ultra';
            if (aPro !== bPro) return aPro ? -1 : 1;
          }
        }

        // 5. Tier priority: Ultra first -> Pro -> Free
        const td = (TIER_PRIORITY[a.tier] ?? 9) - (TIER_PRIORITY[b.tier] ?? 9);
        if (td !== 0) return td;

        // 6. True Sequential Rotation across all available accounts in the tier
        //    (including freshly refilled accounts like shishyan on Dec 31!):
        //    Freshly refilled 100% accounts immediately join the sequence, and accounts rotate in strict LRU order!
        const aFresh = a.wkRemEq >= a.capEq * 0.98 && a.lastUsedEndTs < cursorTs - 2 * HOUR_MS;
        const bFresh = b.wkRemEq >= b.capEq * 0.98 && b.lastUsedEndTs < cursorTs - 2 * HOUR_MS;
        if (aFresh !== bFresh) return aFresh ? -1 : 1;

        if (a.lastUsedEndTs !== b.lastUsedEndTs) return a.lastUsedEndTs - b.lastUsedEndTs;
        return a.wkResetTs - b.wkResetTs;
      });

      const chosen = availList[0];
      const avail = Math.min(chosen.wkRemEq, chosen.h5RemEq);
      const take = Math.min(avail, need);
      const frac = totalNeed > 0 ? take / totalNeed : 1;
      const segEndTs = Math.min(tEnd, cursorTs + frac * (tEnd - tStart));

      chosen.wkRemEq -= take;
      chosen.h5RemEq -= take;
      chosen.curBurstUsedEq += take;
      if (chosen.h5ResetTs === null) chosen.h5ResetTs = cursorTs + 5 * HOUR_MS;
      if (chosen.h5RemEq <= 0.1) {
        chosen.h5RemEq = 0;
        chosen.curBurstUsedEq = 0;
        if (chosen.h5ResetTs <= segEndTs + 30 * 60_000) {
          chosen.h5ResetTs = segEndTs + 2 * HOUR_MS;
        }
      }
      chosen.lastUsedEndTs = segEndTs;
      need -= take;
      activeSimEmail = chosen.email;

      if (elapsedH < 264 && segEndTs > cursorTs + 1000) {
        rawCalSlices.push({
          email: chosen.email,
          shortName: chosen.shortName,
          planTier: chosen.tier,
          startTs: cursorTs,
          endTs: segEndTs,
          eqUsed: take,
          isHold: false,
        });
      }
      cursorTs = segEndTs;
    }

    const totalRem = simAccounts.reduce((s, sa) => s + sa.wkRemEq, 0);
    if (elapsedH < 168 && totalRem < minPoolDuringWeek) minPoolDuringWeek = totalRem;

    if (need > 0.05) {
      const holdFrac = totalNeed > 0 ? need / totalNeed : 1;
      const holdH = dtH * holdFrac;
      holdHours30d += holdH;
      if (elapsedH < 168) holdHours7d += holdH;
      if (!firstHoldIso) {
        firstHoldIso = new Date(cursorTs).toISOString();
        firstHoldType = totalRem > 1.0 ? '5h-cooldown' : 'weekly-empty';
      }
      if (elapsedH < 264 && tEnd > cursorTs + 1000) {
        rawCalSlices.push({
          email: '__HOLD__',
          shortName: totalRem > 1.0 ? '5h Cooldown' : 'Hold Gap',
          planTier: 'hold',
          startTs: cursorTs,
          endTs: tEnd,
          eqUsed: 0,
          isHold: true,
        });
      }
    }

    elapsedH += dtH;
  }

  // Merge strictly non-overlapping sequential slices into clean 11-day calendar allocation blocks
  const mergedCal = [];
  for (const sl of rawCalSlices) {
    const prev = mergedCal[mergedCal.length - 1];
    if (prev && prev.email === sl.email && Math.abs(sl.startTs - prev.endTs) <= 60_000) {
      prev.endTs = sl.endTs;
      prev.eqUsed += sl.eqUsed;
    } else {
      mergedCal.push({ ...sl });
    }
  }
  let markedCurrentBlue = false;
  const calendarBlocks = mergedCal
    .filter((b) => (b.endTs - b.startTs) / HOUR_MS >= 0.25)
    .map((b, idx) => {
      let isCurrentNow = false;
      if (!b.isHold && !markedCurrentBlue) {
        isCurrentNow = true;
        markedCurrentBlue = true;
      }
      return {
        idx: idx + 1,
        email: b.email,
        shortName: b.shortName,
        planTier: b.planTier,
        startIso: new Date(b.startTs).toISOString(),
        endIso: new Date(b.endTs).toISOString(),
        hours: Math.round(((b.endTs - b.startTs) / HOUR_MS) * 10) / 10,
        eqUsed: Math.round(b.eqUsed * 10) / 10,
        unitsUsed: Math.round((b.eqUsed / 100) * UNITS_PER_ULTRA),
        isCurrentNow,
        isHold: b.isHold,
      };
    });

  // 3. Real Active-Work Interleaved 5-Hour + Weekly Switch Schedule (next 24h of active bursts)
  // During active work, a 20% 5-hour Ultra tap is consumed in ~2 hours (~10% Ultra-eq/hr),
  // forcing interleaved 5h bounces back and forth across accounts as 5h taps lock & reopen!
  const activeHourlyBurstEq = Math.max(9.5, bufferedDailyBurnEq / 10);
  const rotAccounts = activeAccounts.map((a) => {
    const capEq = (a.tierScale?.factor ?? 1) * 100;
    const h5CapEq = capEq * (BURST_SHARE_OF_WEEKLY / 100);
    const h5TsRaw = a.combined.h5ResetIso ? new Date(a.combined.h5ResetIso).getTime() : NaN;
    return {
      email: a.email,
      shortName: a.email.split('@')[0],
      tier: a.planTier,
      isInitialCurrent: Boolean(a.isCurrent),
      capEq,
      h5CapEq,
      wkRemEq: a.combined.weeklyEqPct,
      h5RemEq: Math.min(a.combined.weeklyEqPct, a.combined.blueNowEqPct),
      wkResetTs: a.combined.resetTs || now + WEEK_MS,
      h5ResetTs: Number.isFinite(h5TsRaw) && h5TsRaw > now ? h5TsRaw : null,
    };
  });

  const rotRaw = [];
  let rotActiveEmail = rotAccounts.find((r) => r.isInitialCurrent)?.email || null;
  let rotInitDone = false;
  const rotDtH = 0.25; // 15-min precision for 5h tap bounces
  for (let stepIdx = 0; stepIdx < 72; stepIdx++) { // 18 hours of active rotation lookahead
    const tStart = now + stepIdx * rotDtH * HOUR_MS;
    const tEnd = tStart + rotDtH * HOUR_MS;

    for (const ra of rotAccounts) {
      if (ra.wkResetTs <= tStart) {
        ra.wkRemEq = ra.capEq;
        ra.h5RemEq = ra.h5CapEq;
        ra.h5ResetTs = null;
        ra.wkResetTs += WEEK_MS;
      }
      if (ra.h5ResetTs !== null && ra.h5ResetTs <= tStart) {
        ra.h5RemEq = Math.min(ra.wkRemEq, ra.h5CapEq);
        ra.h5ResetTs = null;
      }
    }

    const rotInitObj = rotAccounts.find((r) => r.isInitialCurrent);
    if (!rotInitObj || Math.min(rotInitObj.wkRemEq, rotInitObj.h5RemEq) <= 0.2) {
      rotInitDone = true;
    }

    let need = activeHourlyBurstEq * rotDtH;
    const candidates = rotAccounts
      .filter((ra) => Math.min(ra.wkRemEq, ra.h5RemEq) > 0.2)
      .sort((a, b) => {
        if (!rotInitDone) {
          if (a.isInitialCurrent !== b.isInitialCurrent) return a.isInitialCurrent ? -1 : 1;
        }
        const td = (TIER_PRIORITY[a.tier] ?? 9) - (TIER_PRIORITY[b.tier] ?? 9);
        if (td !== 0) return td;

        // Always prioritize an unlocked Ultra account with expiring weekly surplus (<= 72h & >= 15% left)
        const aHrs = (a.wkResetTs - tStart) / HOUR_MS;
        const bHrs = (b.wkResetTs - tStart) / HOUR_MS;
        const aUrgent = aHrs <= 72 && a.wkRemEq / a.capEq >= 0.15;
        const bUrgent = bHrs <= 72 && b.wkRemEq / b.capEq >= 0.15;
        if (aUrgent !== bUrgent) return aUrgent ? -1 : 1;
        if (aUrgent && bUrgent) return aHrs - bHrs;

        // Stay on current account until its 5h tap finishes
        const aStick = a.email === rotActiveEmail && Math.min(a.wkRemEq, a.h5RemEq) > 0.3;
        const bStick = b.email === rotActiveEmail && Math.min(b.wkRemEq, b.h5RemEq) > 0.3;
        if (aStick !== bStick) return aStick ? -1 : 1;

        return b.wkRemEq - a.wkRemEq;
      });

    let primary = null;
    for (const ra of candidates) {
      if (need <= 0.05) break;
      const avail = Math.min(ra.wkRemEq, ra.h5RemEq);
      if (avail <= 0.05) continue;
      const take = Math.min(avail, need);
      ra.wkRemEq -= take;
      ra.h5RemEq -= take;
      if (ra.h5ResetTs === null) ra.h5ResetTs = tStart + 5 * HOUR_MS;
      need -= take;
      if (!primary) primary = ra;
    }

    if (primary) {
      rotActiveEmail = primary.email;
      const hrsToWk = (primary.wkResetTs - tStart) / HOUR_MS;
      rotRaw.push({
        email: primary.email,
        shortName: primary.shortName,
        planTier: primary.tier,
        startTs: tStart,
        endTs: tEnd,
        urgentExpiry: hrsToWk <= 72,
        wkResetIso: new Date(primary.wkResetTs).toISOString(),
      });
    } else if (need > 0.1) {
      const totalWk = rotAccounts.reduce((s, ra) => s + ra.wkRemEq, 0);
      rotRaw.push({
        email: '__HOLD__',
        shortName: totalWk > 1 ? '5h Cooldown' : 'Pool Empty',
        planTier: 'hold',
        startTs: tStart,
        endTs: tEnd,
        urgentExpiry: false,
        wkResetIso: '',
      });
    }
  }

  // Merge consecutive steps on the same account into crisp interleaved 5h+weekly shifts
  const mergedShifts = [];
  const seenAccounts = new Set();
  for (const s of rotRaw) {
    const prev = mergedShifts[mergedShifts.length - 1];
    if (prev && prev.email === s.email) {
      prev.endTs = s.endTs;
    } else {
      const isReturn = s.email !== '__HOLD__' && seenAccounts.has(s.email);
      if (s.email !== '__HOLD__') seenAccounts.add(s.email);
      mergedShifts.push({
        step: mergedShifts.length + 1,
        email: s.email,
        shortName: s.shortName,
        planTier: s.planTier,
        startTs: s.startTs,
        endTs: s.endTs,
        isReturn,
        isHold: s.email === '__HOLD__',
        urgentExpiry: s.urgentExpiry,
        wkResetIso: s.wkResetIso,
      });
    }
  }
  const interleavedShifts = mergedShifts.slice(0, 7).map((sh) => ({
    step: sh.step,
    email: sh.email,
    shortName: sh.shortName,
    planTier: sh.planTier,
    startIso: new Date(sh.startTs).toISOString(),
    endIso: new Date(sh.endTs).toISOString(),
    durationHours: Math.round(((sh.endTs - sh.startTs) / HOUR_MS) * 10) / 10,
    isReturn: sh.isReturn,
    isHold: sh.isHold,
    urgentExpiry: sh.urgentExpiry,
    wkResetIso: sh.wkResetIso,
  }));

  // Upcoming quota refills across all accounts (in token units: Ultra = 1,000 u, Pro = 200 u)
  const upcomingResets = activeAccounts
    .filter((a) => a.combined.resetTs && a.combined.resetTs > now)
    .sort((a, b) => a.combined.resetTs - b.combined.resetTs)
    .slice(0, 4)
    .map((a) => ({
      email: a.email,
      shortName: a.email.split('@')[0],
      planTier: a.planTier,
      resetIso: a.combined.wkResetIso,
      refillEq: Math.round((a.tierScale?.factor ?? 1) * 100),
      refillUnits: Math.round((a.tierScale?.factor ?? 1) * UNITS_PER_ULTRA),
    }));

  const coveredWithoutHold = holdHours7d === 0;
  const daysCoverageWithResets = coveredWithoutHold
    ? 7
    : Math.round(((new Date(firstHoldIso).getTime() - now) / (24 * HOUR_MS)) * 10) / 10;

  const leftoverUnits = Math.round((currentPoolEq / 100) * UNITS_PER_ULTRA);
  const maxPoolUnits = Math.round((maxPoolEq / 100) * UNITS_PER_ULTRA);
  const consumedUnitsPerDay = Math.round((bufferedDailyBurnEq / 100) * UNITS_PER_ULTRA);
  const earnedUnitsPerDay = Math.round((dailyIncomeEq / 100) * UNITS_PER_ULTRA);
  const daysPerFullUltra = consumedUnitsPerDay > 0 ? Math.round((UNITS_PER_ULTRA / consumedUnitsPerDay) * 10) / 10 : 7.0;

  // Long-horizon GREEN / AMBER / RED sustainability verdict (Week + Month + Quarter)
  let statusLevel = 'green';
  let statusLabel = 'GREEN · Sustainable';
  let statusReason = `At ${consumedUnitsPerDay.toLocaleString()} u/day, a full 1,000 u Ultra lasts ~${daysPerFullUltra} days (earned: ${earnedUnitsPerDay.toLocaleString()} u/day) — sustainable all month & quarter with zero holds.`;
  if (sustainabilityRatioPct > 115 || holdHours7d > 3 || poolPct < 10) {
    statusLevel = 'red';
    statusLabel = 'RED · Hold Risk';
    statusReason =
      sustainabilityRatioPct > 115
        ? `At ${consumedUnitsPerDay.toLocaleString()} u/day, a full 1,000 u Ultra lasts ~${daysPerFullUltra} days (earned: ${earnedUnitsPerDay.toLocaleString()} u/day) — pool hits 0 u around ${new Date(firstHoldIso || currentPoolExpiresIso).toLocaleString('en-US', { month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' })} unless pace eases.`
        : `Low leftover quota (${leftoverUnits.toLocaleString()} u · ${poolPct}%) with ~${Math.round(holdHours7d)}h hold risk over the next 7 days.`;
  } else if (sustainabilityRatioPct > 90 || holdHours30d > 0 || poolPct <= 30) {
    statusLevel = 'amber';
    statusLabel = 'AMBER · Tight Pace';
    statusReason = `At ${consumedUnitsPerDay.toLocaleString()} u/day, a full 1,000 u Ultra lasts ~${daysPerFullUltra} days (earned: ${earnedUnitsPerDay.toLocaleString()} u/day) — manageable across the month with sequential switching.`;
  }

  return {
    unitsPerUltra: UNITS_PER_ULTRA,
    leftoverUnits,
    maxPoolUnits,
    consumedUnitsPerDay,
    earnedUnitsPerDay,
    daysPerFullUltra,
    currentPoolEq,
    maxPoolEq,
    poolPct,
    readyNowEq,
    rawDailyBurnEq: rawRate,
    bufferedDailyBurnEq,
    dailyIncomePoolPct,
    dailyBurnPoolPct,
    sustainabilityRatioPct,
    statusLevel,
    statusLabel,
    statusReason,
    bufferPct: 10,
    rateSource: dailyBurnInfo.source,
    currentPoolExpiresIso,
    coveredWithoutHold,
    firstHoldIso,
    firstHoldType,
    holdHours: Math.round(holdHours7d * 10) / 10,
    holdHours30d: Math.round(holdHours30d * 10) / 10,
    daysCoverageWithResets,
    minPoolDuringWeek: Math.round(minPoolDuringWeek * 10) / 10,
    resetsCount,
    upcomingResets,
    interleavedShifts,
    calendarBlocks,
  };
}

async function getAccountsPayload({ forceLiveRefresh = false, activeOnlyRefresh = false } = {}) {
  await ensureCoreRunning();

  if (forceLiveRefresh) {
    await refreshAllAccountsLive(true);
  } else if (activeOnlyRefresh) {
    await refreshActiveAccountLive();
  } else if (Date.now() - lastLiveRefreshAt >= LIVE_REFRESH_TTL_MS) {
    await refreshAllAccountsLive(false);
  }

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
  const fallbackActive = (Array.isArray(rawList) ? rawList : []).find((x) => x.is_active)?.email?.toLowerCase() || '';
  const singleCurrentEmail = activeClassicEmail || activeIdeEmail || activeAgyEmail || fallbackActive;

  const accounts = (Array.isArray(rawList) ? rawList : []).map((a) => {
    const email = (a.email || '').trim();
    const emailLower = email.toLowerCase();
    const detectedTier = detectPlanTier(a.quota);
    const manualTier = manualOverrides[emailLower];
    const planTier = TIER_SCALE[manualTier] ? manualTier : detectedTier;
    const tierScale = TIER_SCALE[planTier];
    const { gemini, backup } = parseAccountQuotas(a.quota, tierScale.factor);

    const acct = {
      id: a.id || email,
      email,
      name: a.name || '',
      planTier,
      detectedTier,
      tierOverridden: Boolean(manualTier),
      tierScale,
      isForbidden: Boolean(a.quota?.is_forbidden),
      isCurrent: Boolean(singleCurrentEmail) && emailLower === singleCurrentEmail,
      gemini,
      backup,
      isNextPreferred: false,
      combined: null,
    };
    acct.combined = computeCombinedMetrics(acct);
    return acct;
  });

  // Record 30m history & compute unified pool forecast + optimal switching path
  const history = recordHistorySnapshot(accounts);
  const dailyBurnInfo = calculateDailyBurnRate(accounts, history);
  const unifiedPool = simulateUnifiedPool(accounts, dailyBurnInfo);
  const optimalPath = buildOptimalPath(accounts);

  // Next preferred = first non-current account in the optimal switching path
  const nextStep = optimalPath.find((step) => !step.isCurrent);
  const nextPreferredEmail = nextStep?.email || null;
  for (const a of accounts) {
    a.isNextPreferred = Boolean(nextPreferredEmail && a.email === nextPreferredEmail);
  }

  // Sort display list: Currently In Use first -> Optimal Switch Path order
  const pathRank = new Map(optimalPath.map((p) => [p.email, p.step]));
  accounts.sort((a, b) => {
    if (a.isCurrent !== b.isCurrent) return a.isCurrent ? -1 : 1;
    if (a.isNextPreferred !== b.isNextPreferred) return a.isNextPreferred ? -1 : 1;
    return (pathRank.get(a.email) ?? 99) - (pathRank.get(b.email) ?? 99);
  });

  lastPollAt = Date.now();
  evaluateEarlyWarnings(accounts, nextPreferredEmail);

  const observedTsList = (Array.isArray(rawList) ? rawList : [])
    .map((a) => a?.quota?.quota_groups?.[0]?.buckets?.[0]?.observed_at)
    .filter((t) => Number.isFinite(t) && t > 0);
  const newestObservedMs = observedTsList.length ? Math.max(...observedTsList) : lastPollAt;

  return {
    accounts,
    currentEmail: singleCurrentEmail || null,
    nextPreferredEmail,
    unifiedPool,
    optimalPath,
    serviceStatus: statusRes.stdout || statusRes.stderr || 'unknown',
    refreshIntervalMs: REFRESH_INTERVAL_MS,
    checkedAt: new Date(lastPollAt).toISOString(),
    quotaObservedAt: new Date(newestObservedMs).toISOString(),
  };
}

function startGoogleOAuthLogin() {
  return new Promise((resolve) => {
    if (activeLogin.state === 'pending' && activeLogin.authUrl && activeLogin.child) {
      resolve({ ok: true, state: 'pending', authUrl: activeLogin.authUrl });
      return;
    }
    if (activeLogin.child) {
      try { activeLogin.child.kill('SIGTERM'); } catch {}
    }
    activeLogin = { state: 'pending', authUrl: null, email: null, error: null, child: null };
    const child = spawn(RUNTIME_NODE, [RUNTIME_CLI, 'account', 'login'], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    activeLogin.child = child;
    let resolved = false;
    let combined = '';
    const done = (payload) => { if (!resolved) { resolved = true; resolve(payload); } };
    const timer = setTimeout(() => done({ ok: false, error: 'Timed out waiting for Google OAuth sign-in URL.' }), 15_000);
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
        activeLogin.state = code === 0 ? 'succeeded' : 'failed';
        if (code !== 0) activeLogin.error = combined.trim().slice(-250) || `Exited with code ${code}`;
      }
      done({ ok: activeLogin.state === 'succeeded', ...activeLogin, child: undefined });
    });
  });
}

const server = http.createServer(async (req, res) => {
  try {
    setCors(req, res);
    if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }

    const url = new URL(req.url || '/', `http://${HOST}:${PORT}`);
    const pathname = url.pathname;

    if (pathname === '/api/health') {
      return sendJson(req, res, 200, {
        ok: true,
        app: 'GuruKulaDesam Quota Monitor',
        version: '2.0.0',
        host: os.hostname(),
        refreshIntervalMinutes: 30,
        timestamp: new Date().toISOString(),
      });
    }

    if (pathname === '/api/accounts' && req.method === 'GET') {
      const force = url.searchParams.get('refresh') === '1' || url.searchParams.get('force') === '1';
      return sendJson(req, res, 200, await getAccountsPayload({ forceLiveRefresh: force }));
    }

    if (pathname === '/api/accounts/tier' && req.method === 'POST') {
      const body = await readJsonBody(req);
      const email = String(body.email || '').trim().toLowerCase();
      const tier = ['auto', 'ultra', 'pro', 'free'].includes(body.tier) ? body.tier : 'auto';
      if (!email) return sendJson(req, res, 400, { ok: false, error: 'Missing email' });
      saveAccountTier(email, tier);
      return sendJson(req, res, 200, { ok: true, email, tier });
    }

    if (pathname === '/api/test-notification' && req.method === 'POST') {
      sendDesktopNotification(
        'GuruKulaDesam Quota Monitor Active',
        'Desktop early-warnings enabled: alerts at 15% (low) and 5% (critical) 5h quota, plus 24h expiring Ultra reminders.',
        'normal',
      );
      return sendJson(req, res, 200, { ok: true });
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

    if (pathname === '/mountain-ridge-bg.jpg') {
      const bgPath = path.join(__dirname, 'mountain-ridge-bg.jpg');
      if (fs.existsSync(bgPath)) {
        res.writeHead(200, { 'Content-Type': 'image/jpeg', 'Cache-Control': 'public, max-age=86400' });
        res.end(fs.readFileSync(bgPath));
        return;
      }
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

// Background 2-minute live poll of the currently active account + any Ultra whose 5h reset just passed
setInterval(() => {
  getAccountsPayload({ activeOnlyRefresh: true }).catch(() => {});
}, ACTIVE_WATCH_INTERVAL_MS);

// Background 5-minute full 6-account live Google sync + history tracking
setInterval(() => {
  getAccountsPayload({ forceLiveRefresh: true }).catch(() => {});
}, FULL_WATCH_INTERVAL_MS);

server.listen(PORT, HOST, () => {
  console.log(`[GuruKulaDesam Quota Monitor] Listening on http://${HOST}:${PORT}/ (2m active watch + 5m full Google sync)`);
  ensureCoreRunning().then(() => getAccountsPayload({ forceLiveRefresh: true }).catch(() => {})).catch(() => {});
});
