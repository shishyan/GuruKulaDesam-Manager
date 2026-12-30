#!/usr/lib/antigravity-manager/resources/standalone/node/node
/**
 * GuruKulaDesam Quota Monitor — Encrypted 30-Minute Publisher
 * -----------------------------------------------------------
 * Fetches the live quota summary from http://127.0.0.1:47890/api/accounts
 * (zero OAuth tokens), encrypts it with AES-256-GCM using the local Admin
 * Passphrase (~/.config/GuruKulaDesam-Manager/admin-passphrase), and pushes
 * ONLY quota/snapshot.enc.json (and quota/index.html when --with-html is set)
 * to https://gurukuladesam.org/quota/ via an isolated temporary clone.
 */

import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const CONFIG_DIR = path.join(os.homedir(), '.config', 'GuruKulaDesam-Manager');
const PASS_FILE = path.join(CONFIG_DIR, 'admin-passphrase');
const SITE_REPO_URL = 'https://github.com/shishyan/Vedic-Wisdom-Institute.git';
const SNAPSHOT_REPO_URL = 'https://github.com/shishyan/GuruKulaDesam-Manager.git';
const SNAPSHOT_BRANCH = 'quota-snapshot';
const LOCAL_API = 'http://127.0.0.1:47890/api/accounts?refresh=1';
const WITH_HTML = process.argv.includes('--with-html');

function getOrCreatePassphrase() {
  fs.mkdirSync(CONFIG_DIR, { recursive: true });
  if (fs.existsSync(PASS_FILE)) {
    const existing = fs.readFileSync(PASS_FILE, 'utf-8').trim();
    if (existing.length >= 6) return existing;
  }
  const generated = `GKD-${crypto.randomBytes(3).toString('hex').toUpperCase()}-${crypto.randomBytes(3).toString('hex').toUpperCase()}`;
  fs.writeFileSync(PASS_FILE, generated + '\n', { mode: 0o600 });
  fs.chmodSync(PASS_FILE, 0o600);
  return generated;
}

function encryptPayload(obj, passphrase) {
  const salt = crypto.randomBytes(16);
  const iv = crypto.randomBytes(12);
  const iterations = 120_000;
  const key = crypto.pbkdf2Sync(passphrase, salt, iterations, 32, 'sha256');
  const cipher = crypto.createCipheriv('aes-256-gcm', key, iv);
  const plaintext = Buffer.from(JSON.stringify(obj), 'utf-8');
  const ciphertext = Buffer.concat([cipher.update(plaintext), cipher.final()]);
  const authTag = cipher.getAuthTag();
  // Web Crypto AES-GCM expects ciphertext || authTag concatenated
  const combined = Buffer.concat([ciphertext, authTag]);

  return {
    v: 1,
    alg: 'AES-256-GCM',
    kdf: 'PBKDF2-SHA256',
    iter: iterations,
    salt: salt.toString('base64'),
    iv: iv.toString('base64'),
    data: combined.toString('base64'),
    updatedAt: new Date().toISOString(),
  };
}

function git(cwd, args) {
  return execFileSync('git', args, { cwd, encoding: 'utf-8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
}

async function main() {
  const passphrase = getOrCreatePassphrase();

  const res = await fetch(LOCAL_API, { signal: AbortSignal.timeout(60_000) });
  if (!res.ok) throw new Error(`Local quota API returned HTTP ${res.status}`);
  const live = await res.json();

  // Strip to strictly read-only quota display fields (zero credentials)
  const sanitized = {
    checkedAt: live.checkedAt,
    quotaObservedAt: live.quotaObservedAt || live.checkedAt,
    currentEmail: live.currentEmail,
    nextPreferredEmail: live.nextPreferredEmail,
    unifiedPool: live.unifiedPool,
    optimalPath: live.optimalPath,
    accounts: (live.accounts || []).map((a) => ({
      email: a.email,
      planTier: a.planTier,
      tierScale: a.tierScale,
      isCurrent: a.isCurrent,
      isNextPreferred: a.isNextPreferred,
      isForbidden: a.isForbidden,
      combined: a.combined,
      backup: a.backup,
    })),
  };

  const encrypted = encryptPayload(sanitized, passphrase);
  const encJson = JSON.stringify(encrypted, null, 2) + '\n';

  // 1. Instant-delivery push to dedicated `quota-snapshot` branch on GuruKulaDesam-Manager
  //    (zero GitHub Pages rebuild! Served in ~3s via raw.githubusercontent.com)
  const snapDir = fs.mkdtempSync(path.join(os.tmpdir(), 'gkd-quota-snap-'));
  try {
    git(snapDir, ['init', '-b', SNAPSHOT_BRANCH]);
    git(snapDir, ['remote', 'add', 'origin', SNAPSHOT_REPO_URL]);
    fs.writeFileSync(path.join(snapDir, 'snapshot.enc.json'), encJson);
    git(snapDir, ['add', 'snapshot.enc.json']);
    git(snapDir, ['commit', '-m', `chore(quota): snapshot ${encrypted.updatedAt}`]);
    git(snapDir, ['push', '--force', 'origin', SNAPSHOT_BRANCH]);
    console.log(`[gkd-quota-publish] Instant snapshot pushed to ${SNAPSHOT_BRANCH} at ${encrypted.updatedAt}`);
  } finally {
    fs.rmSync(snapDir, { recursive: true, force: true });
  }

  // 2. Only touch Vedic-Wisdom-Institute when --with-html is explicitly passed (UI updates)
  if (!WITH_HTML) return;

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'gkd-quota-pub-'));
  try {
    git(tmpDir, ['clone', '--depth', '1', '--filter=blob:none', '--sparse', '--branch', 'main', SITE_REPO_URL, '.']);
    git(tmpDir, ['sparse-checkout', 'set', '--no-cone', '/quota']);

    const quotaDir = path.join(tmpDir, 'quota');
    fs.mkdirSync(quotaDir, { recursive: true });
    fs.writeFileSync(path.join(quotaDir, 'snapshot.enc.json'), encJson);
    fs.copyFileSync(path.join(__dirname, 'quota-remote.html'), path.join(quotaDir, 'index.html'));
    const bgSrc = path.join(__dirname, 'mountain-ridge-bg.jpg');
    if (fs.existsSync(bgSrc)) {
      fs.copyFileSync(bgSrc, path.join(quotaDir, 'mountain-ridge-bg.jpg'));
    }

    git(tmpDir, ['add', 'quota/']);
    const status = git(tmpDir, ['status', '--porcelain']);
    if (!status) {
      console.log('[gkd-quota-publish] No HTML changes to publish.');
      return;
    }

    git(tmpDir, ['commit', '-m', 'feat(quota): update admin-only GuruKulaDesam Quota Monitor UI']);

    // Rebase-retry in case a parallel site job pushed to main
    for (let attempt = 1; attempt <= 3; attempt++) {
      try {
        git(tmpDir, ['push', 'origin', 'main']);
        console.log(`[gkd-quota-publish] Published encrypted snapshot at ${encrypted.updatedAt}`);
        break;
      } catch (err) {
        if (attempt === 3) throw err;
        git(tmpDir, ['pull', '--rebase', 'origin', 'main']);
      }
    }
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error('[gkd-quota-publish] FAILED:', err instanceof Error ? err.message : String(err));
  process.exit(1);
});
