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
const REFRESH_INTERVAL_MS = 30 * 60 * 1000; // 30 minutes
const ALERT_WATCH_INTERVAL_MS = 10 * 60 * 1000; // 10-minute early-warning watch
const LOW_5H_THRESHOLD_PCT = 15;
const CRITICAL_5H_THRESHOLD_PCT = 5;
const ICON_PATH = path.join(__dirname, 'icon.svg');
const BURST_SHARE_OF_WEEKLY = 20.0; // 1 full 5h burst = 1/5th (20%) of weekly tank
const BUFFER_MULTIPLIER = 1.10; // +10% safety margin on consumption rate

const RUNTIME_NODE = '/usr/lib/antigravity-manager/resources/standalone/node/node';
const RUNTIME_CLI = '/usr/lib/antigravity-manager/resources/standalone/cli/main.cjs';
const CLASSIC_STORAGE_PATH = path.join(os.homedir(), '.config', 'Antigravity', 'app_storage.json');
const CONFIG_DIR = path.join(os.homedir(), '.config', 'GuruKulaDesam-Manager');
const TIERS_FILE = path.join(CONFIG_DIR, 'account-tiers.json');
const HISTORY_FILE = path.join(CONFIG_DIR, 'quota-history.json');

const TIER_SCALE = {
  ultra: { label: 'Ultra', factor: 1.0, barWidthPct: 100 },
  pro: { label: 'Pro (1/5×)', factor: 0.2, barWidthPct: 20 },
  free: { label: 'Free (1/10×)', factor: 0.1, barWidthPct: 10 },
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

function sendDesktopNotification(title, body, urgency = 'normal') {
  const args = [
    '--app-name=GuruKulaDesam Quota Monitor',
    `--urgency=${urgency}`,
    '-t',
    urgency === 'critical' ? '15000' : '9000',
  ];
  if (fs.existsSync(ICON_PATH)) args.push('-i', ICON_PATH);
  args.push(title, body);
  execFile('notify-send', args, { timeout: 5000 }, () => {});
}

function evaluateEarlyWarnings(accounts, nextPreferredEmail) {
  const current = accounts.find((a) => a.isCurrent);
  const nextAcct = accounts.find((a) => a.email === nextPreferredEmail);
  const nextHint = nextAcct
    ? `Switch next to ${nextAcct.email} (${Math.round(nextAcct.combined.weeklyPct)}% weekly).`
    : 'Check GuruKulaDesam Quota Monitor for your next account.';

  if (current) {
    const h5 = current.combined.fiveHourPct;
    const wk = current.combined.weeklyPct;
    const winKey = current.combined.h5ResetIso || new Date().toISOString().slice(0, 13);

    if (h5 <= CRITICAL_5H_THRESHOLD_PCT || wk <= CRITICAL_5H_THRESHOLD_PCT) {
      const k = `crit:${current.email}:${winKey}`;
      if (!sentAlerts.has(k)) {
        sentAlerts.add(k);
        sendDesktopNotification(
          'Quota Almost Empty — Switch Now',
          `${current.email} is at ${Math.round(h5)}% (5h) / ${Math.round(wk)}% (weekly). Finish this step — ${nextHint}`,
          'critical',
        );
      }
    } else if (h5 <= LOW_5H_THRESHOLD_PCT) {
      const k = `low:${current.email}:${winKey}`;
      if (!sentAlerts.has(k)) {
        sentAlerts.add(k);
        sendDesktopNotification(
          '5-Hour Quota Below 15% — Plan Switch',
          `${current.email} has ${Math.round(h5)}% left in its 5h tap. ${nextHint}`,
          'normal',
        );
      }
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
          `${a.email} still has ${Math.round(a.combined.weeklyPct)}% weekly quota resetting soon — switch to it so it isn't wasted.`,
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
  if (h5 < 5) alertState = 'tap-closed';
  else if (wk < 25) alertState = 'weekly-low';
  else if (surplusPct >= 25 && weeklyHoursLeft <= 72) alertState = 'use-soon';

  return {
    weeklyPct: wk,
    weeklyEqPct: Math.round(wk * factor * 10) / 10,
    fiveHourPct: h5,
    blueNowPct,
    blueNowEqPct: Math.round(blueNowPct * factor * 10) / 10,
    greenReservePct,
    greenReserveEqPct: Math.round(greenReservePct * factor * 10) / 10,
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

  if (recent.length >= 2) {
    const spanHours = (recent[recent.length - 1].ts - recent[0].ts) / 3_600_000;
    if (spanHours >= 2.0) {
      let totalBurnEq = 0;
      for (let i = 1; i < recent.length; i++) {
        const prev = recent[i - 1].accounts || {};
        const curr = recent[i].accounts || {};
        for (const [email, val] of Object.entries(curr)) {
          if (prev[email] && typeof prev[email].wkEq === 'number' && typeof val.wkEq === 'number') {
            const drop = prev[email].wkEq - val.wkEq;
            // Only count downward consumption; ignore upward weekly resets
            if (drop > 0 && drop < 80) totalBurnEq += drop;
          }
        }
      }
      if (totalBurnEq > 0.5) {
        const perDay = (totalBurnEq / spanHours) * 24;
        return {
          rawDailyBurnEq: Math.round(perDay * 10) / 10,
          source: '24h-live-tracking',
          spanHours: Math.round(spanHours * 10) / 10,
        };
      }
    }
  }

  // Fallback: compute observed daily burn across all accounts from their current weekly cycles
  let inferredDaily = 0;
  for (const a of accounts) {
    const factor = a.tierScale?.factor ?? 1.0;
    const usedEq = Math.max(0, (100 - a.combined.weeklyPct) * factor);
    if (usedEq <= 0.1) continue;
    const elapsedDays = Math.max(0.5, 7 - a.combined.weeklyHoursLeft / 24);
    inferredDaily += usedEq / elapsedDays;
  }
  return {
    rawDailyBurnEq: Math.round(Math.max(10, inferredDaily) * 10) / 10,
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
    const tDiff = (TIER_PRIORITY[a.planTier] ?? 9) - (TIER_PRIORITY[b.planTier] ?? 9);
    if (tDiff !== 0) return tDiff;

    const aOpen = a.combined.fiveHourPct >= 5 && a.combined.weeklyPct >= 5;
    const bOpen = b.combined.fiveHourPct >= 5 && b.combined.weeklyPct >= 5;
    if (aOpen !== bOpen) return aOpen ? -1 : 1;

    // Within open accounts of the same tier: use expiring surplus first!
    const aExpiring = a.combined.weeklyHoursLeft <= 72 && a.combined.weeklyPct >= 25;
    const bExpiring = b.combined.weeklyHoursLeft <= 72 && b.combined.weeklyPct >= 25;
    if (aExpiring !== bExpiring) return aExpiring ? -1 : 1;
    if (aExpiring && bExpiring) return a.combined.weeklyHoursLeft - b.combined.weeklyHoursLeft;

    // Otherwise highest weekly remaining first
    return b.combined.weeklyPct - a.combined.weeklyPct;
  });

  return scored.map((a, idx) => {
    let reason = '';
    if (a.planTier !== 'ultra') reason = 'Pro reserve (use after Ultra)';
    else if (a.combined.alertState === 'tap-closed') reason = '5h tap cooling down';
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
 * Simulate the unified pool hour-by-hour for the next 7 days (168 hours)
 * at bufferedDailyBurn = rawDailyBurn * 1.10 (+10% margin), factoring in exact
 * weekly reset times of every account so we know:
 *  - When current tank (without resets) would run dry
 *  - Whether we cover the entire next 7 days with ZERO hold periods
 *  - Exact calendar date/time of first potential hold (if any)
 */
function simulateUnifiedPool(accounts, dailyBurnInfo) {
  const now = Date.now();
  const maxPoolEq = Math.round(accounts.reduce((s, a) => s + (a.tierScale?.factor ?? 1) * 100, 0) * 10) / 10;
  const currentPoolEq = Math.round(accounts.reduce((s, a) => s + a.combined.weeklyEqPct, 0) * 10) / 10;
  const readyNowEq = Math.round(accounts.reduce((s, a) => s + a.combined.blueNowEqPct, 0) * 10) / 10;

  const rawRate = dailyBurnInfo.rawDailyBurnEq;
  const bufferedDailyBurnEq = Math.round(rawRate * BUFFER_MULTIPLIER * 10) / 10;
  const hourlyBurnEq = bufferedDailyBurnEq / 24;

  // 1. Current pool expiry (ignoring future resets)
  const hoursCurrentLasts = hourlyBurnEq > 0 ? currentPoolEq / hourlyBurnEq : 999;
  const currentPoolExpiresIso = new Date(now + Math.min(30 * 24, hoursCurrentLasts) * 3_600_000).toISOString();

  // 2. Hour-by-hour 7-day simulation WITH scheduled weekly resets
  const simAccounts = accounts
    .filter((a) => !a.isForbidden)
    .map((a) => ({
      email: a.email,
      tier: a.planTier,
      capEq: (a.tierScale?.factor ?? 1) * 100,
      remEq: a.combined.weeklyEqPct,
      resetTs: a.combined.resetTs || now + 7 * 24 * 3_600_000,
    }));

  let firstHoldIso = null;
  let holdHours = 0;
  let minPoolDuringWeek = currentPoolEq;
  let resetsCount = 0;

  for (let h = 1; h <= 168; h++) {
    const t = now + h * 3_600_000;
    // Apply any account whose weekly tank resets this hour
    for (const sa of simAccounts) {
      if (sa.resetTs <= t) {
        sa.remEq = sa.capEq;
        sa.resetTs += 7 * 24 * 3_600_000;
        resetsCount += 1;
      }
    }

    // Consume hourlyBurnEq following optimal order (Ultra earliest reset -> Ultra -> Pro)
    let need = hourlyBurnEq;
    const order = [...simAccounts].sort((a, b) => {
      const td = (TIER_PRIORITY[a.tier] ?? 9) - (TIER_PRIORITY[b.tier] ?? 9);
      if (td !== 0) return td;
      return a.resetTs - b.resetTs;
    });
    for (const sa of order) {
      if (need <= 0) break;
      const take = Math.min(sa.remEq, need);
      sa.remEq -= take;
      need -= take;
    }

    const totalRem = simAccounts.reduce((s, sa) => s + sa.remEq, 0);
    if (totalRem < minPoolDuringWeek) minPoolDuringWeek = totalRem;

    if (need > 0.01) {
      holdHours += 1;
      if (!firstHoldIso) firstHoldIso = new Date(t).toISOString();
    }
  }

  // Next upcoming reset across Ultra accounts
  const upcomingResets = accounts
    .filter((a) => a.combined.resetTs && a.combined.resetTs > now)
    .sort((a, b) => a.combined.resetTs - b.combined.resetTs)
    .slice(0, 3)
    .map((a) => ({
      email: a.email,
      shortName: a.email.split('@')[0],
      planTier: a.planTier,
      resetIso: a.combined.wkResetIso,
      refillEq: Math.round((a.tierScale?.factor ?? 1) * 100),
    }));

  const coveredWithoutHold = holdHours === 0;
  const daysCoverageWithResets = coveredWithoutHold
    ? 7
    : Math.round(((new Date(firstHoldIso).getTime() - now) / (24 * 3_600_000)) * 10) / 10;

  return {
    currentPoolEq,
    maxPoolEq,
    poolPct: maxPoolEq > 0 ? Math.round((currentPoolEq / maxPoolEq) * 100) : 0,
    readyNowEq,
    rawDailyBurnEq: rawRate,
    bufferedDailyBurnEq,
    bufferPct: 10,
    rateSource: dailyBurnInfo.source,
    currentPoolExpiresIso,
    coveredWithoutHold,
    firstHoldIso,
    holdHours,
    daysCoverageWithResets,
    minPoolDuringWeek: Math.round(minPoolDuringWeek * 10) / 10,
    resetsCount,
    upcomingResets,
  };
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
    const isActiveClassic =
      Boolean(a.is_active || a.is_active_classic) ||
      (Boolean(activeClassicEmail) && emailLower === activeClassicEmail);
    const isActiveIde =
      Boolean(a.is_active_ide) || (Boolean(activeIdeEmail) && emailLower === activeIdeEmail);
    const isActiveAgy =
      Boolean(a.is_active_agy) || (Boolean(activeAgyEmail) && emailLower === activeAgyEmail);

    const acct = {
      id: a.id || email,
      email,
      name: a.name || '',
      planTier,
      detectedTier,
      tierOverridden: Boolean(manualTier),
      tierScale,
      isForbidden: Boolean(a.quota?.is_forbidden),
      isCurrent: isActiveClassic || isActiveIde || isActiveAgy,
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

  return {
    accounts,
    currentEmail: activeClassicEmail || activeIdeEmail || activeAgyEmail || null,
    nextPreferredEmail,
    unifiedPool,
    optimalPath,
    serviceStatus: statusRes.stdout || statusRes.stderr || 'unknown',
    refreshIntervalMs: REFRESH_INTERVAL_MS,
    checkedAt: new Date(lastPollAt).toISOString(),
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
      return sendJson(req, res, 200, await getAccountsPayload());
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

// Background 10-minute early-warning watch + quota history tracking
setInterval(() => {
  getAccountsPayload().catch(() => {});
}, ALERT_WATCH_INTERVAL_MS);

server.listen(PORT, HOST, () => {
  console.log(`[GuruKulaDesam Quota Monitor] Listening on http://${HOST}:${PORT}/ (10m early-warning watch + 30m UI/cloud sync)`);
  ensureCoreRunning().then(() => getAccountsPayload().catch(() => {})).catch(() => {});
});
