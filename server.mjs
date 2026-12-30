#!/usr/lib/antigravity-manager/resources/standalone/node/node
/**
 * GuruKulaDesam Manager — Local Account & Quota Server
 * ----------------------------------------------------
 * Focused, zero-bloat local server on 127.0.0.1:47890 for viewing
 * live 5-Hour & Weekly quotas across your Google accounts and manually
 * switching Classic, IDE, or agy CLI in one click.
 *
 * Security:
 * - Binds strictly to 127.0.0.1 (never 0.0.0.0).
 * - Never exposes raw OAuth tokens to the browser.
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

const RUNTIME_NODE = '/usr/lib/antigravity-manager/resources/standalone/node/node';
const RUNTIME_CLI = '/usr/lib/antigravity-manager/resources/standalone/cli/main.cjs';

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

function safeJson(txt, fallback = null) {
  if (!txt) return fallback;
  try {
    return JSON.parse(txt);
  } catch {
    return fallback;
  }
}

function normalizeQuotaGroups(quota) {
  const groups = Array.isArray(quota?.quota_groups) ? quota.quota_groups : [];
  return groups.map((g) => {
    const buckets = Array.isArray(g.buckets) ? g.buckets : [];
    const fiveHour = buckets.find((b) => b.window === '5h');
    const weekly = buckets.find((b) => b.window === 'weekly');
    return {
      name: g.display_name || 'Models',
      description: g.description || '',
      fiveHour: fiveHour
        ? {
            pct: Math.round((Number(fiveHour.remaining_fraction) || 0) * 1000) / 10,
            resetTime: fiveHour.reset_time || '',
            note: fiveHour.description || '',
          }
        : null,
      weekly: weekly
        ? {
            pct: Math.round((Number(weekly.remaining_fraction) || 0) * 1000) / 10,
            resetTime: weekly.reset_time || '',
            note: weekly.description || '',
          }
        : null,
    };
  });
}

async function getAccountsPayload() {
  const [listRes, curClassic, curIde, curAgy, statusRes] = await Promise.all([
    runCli(['account', 'list']),
    runCli(['account', 'current', '--target', 'classic']),
    runCli(['account', 'current', '--target', 'ide']),
    runCli(['account', 'current', '--target', 'agy']),
    runCli(['service', 'status']),
  ]);

  const rawList = safeJson(listRes.stdout, []);
  const accounts = (Array.isArray(rawList) ? rawList : [])
    .map((a) => ({
      id: a.id || a.email,
      email: a.email || '',
      name: a.name || '',
      avatarUrl: a.avatar_url || '',
      status: a.status || 'active',
      isForbidden: Boolean(a.quota?.is_forbidden),
      isActiveClassic: Boolean(a.is_active || a.is_active_classic),
      isActiveIde: Boolean(a.is_active_ide),
      isActiveAgy: Boolean(a.is_active_agy),
      quotaGroups: normalizeQuotaGroups(a.quota),
    }))
    .sort((a, b) => a.email.localeCompare(b.email));

  return {
    accounts,
    current: {
      classic: safeJson(curClassic.stdout, null),
      ide: safeJson(curIde.stdout, null),
      agy: safeJson(curAgy.stdout, null),
    },
    serviceStatus: statusRes.stdout || statusRes.stderr || 'unknown',
    checkedAt: new Date().toISOString(),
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
            ? 'Another sign-in window is already active. Complete it or restart the service.'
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
        app: 'GuruKulaDesam Manager',
        version: '1.0.0',
        host: os.hostname(),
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

    if (pathname === '/api/accounts/switch' && req.method === 'POST') {
      const body = await readJsonBody(req);
      const accountId = String(body.accountId || '').trim();
      const target = ['classic', 'ide', 'agy'].includes(body.target) ? body.target : 'classic';
      if (!accountId) return sendJson(req, res, 400, { ok: false, error: 'Missing accountId' });
      const r = await runCli(['account', 'switch', accountId, '--target', target], 30_000);
      return sendJson(req, res, r.ok ? 200 : 500, {
        ok: r.ok,
        target,
        accountId,
        message: r.stdout || r.stderr,
      });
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

server.listen(PORT, HOST, () => {
  console.log(`[GuruKulaDesam Manager] Listening on http://${HOST}:${PORT}/`);
});
