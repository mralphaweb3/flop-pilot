#!/usr/bin/env node
/**
 * FLOP Pilot (v1.4.2 — Strict Cooperative Offer & High-Speed Settlement Edition)
 * Local Web Dashboard & Automated Agent for FLOP Testnet.
 *
 * Key Reliability & Speed Fixes (v1.4.0):
 * - Cooperative Signed Offers (`via: "offer"` + `FLOP_INDEXER_URL=https://flopmesh.com`):
 *   Eliminates `PendingAck` 22-minute lockups caused by legacy `via: "force"` opens.
 *   Miners co-sign the channel open off-chain so channels open immediately and settle
 *   in ~10-30 seconds with zero stuck refunds.
 * - Live FLOPMesh Offer Feed (`/api/session-offers` + `/live` queue intelligence):
 *   Fetches fresh non-expired signed offers right before every session, auto-matches
 *   each miner's exact `minEscrow`, and ranks idle, low-latency GPUs first.
 * - Fast Failover & Non-Blocking Cooldown:
 *   If an offer expires or a miner is busy off-chain, it fails in seconds BEFORE locking
 *   any FLOP on-chain and immediately moves to the next active GPU.
 * - Fast Multi-Session Pacing (2s between settled sessions) for rapid daily voucher farming.
 *
 * Run:
 *   node --dns-result-order=ipv4first flop-pilot.mjs
 */

import http from "node:http";
import { readFileSync, writeFileSync, mkdirSync, renameSync, existsSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { randomBytes } from "node:crypto";
import { spawn } from "node:child_process";
import { Keyring } from "@polkadot/keyring";
import { cryptoWaitReady, decodeAddress } from "@polkadot/util-crypto";
import { hexToU8a, u8aToHex } from "@polkadot/util";
import * as sdk from "@flop-labs/sdk";

// ============================================================================
// 1. CONSTANTS, INDEXER & FALLBACK MINERS
// ============================================================================

const VERSION = "1.4.2";
const DEFAULT_MAX_TOKENS = 64;
const PROBE_TIMEOUT_MS = 15000;
const PROBE_CONCURRENCY = 6;
const SESSION_WALL_TIMEOUT_MS = 3 * 60e3; // 3-minute hard wall-clock guard
const UNIT = 10n ** 18n;
const TESTNET_GENESIS = "0x918abd58fb16306b30ef3886514cfaebffecb4de43e82b6f8ec4795c43cfd800";
const RPC_DEFAULT = process.env.FLOP_RPC || "wss://testnet.flop.network";
const INDEXER_URL = process.env.FLOP_INDEXER_URL || "https://flopmesh.com";
const FLOPSCAN = "https://testnet.flopscan.io";
const GATEWAY = "https://gateway.testnet.flop.network";
const GITHUB_ISSUES = [1884, 1338];
const SS58_RE = /^5[1-9A-HJ-NP-Za-km-z]{47}$/;
const B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

// Ensure @flop-labs/sdk uses the live cooperative offer indexer by default
if (!process.env.FLOP_INDEXER_URL) {
  process.env.FLOP_INDEXER_URL = INDEXER_URL;
}

const SESSION_SECONDS = 1200;
const BLOCK_SECONDS = 1.16;
const FEE_RESERVE = 15000000000000000n; // 0.015 FLOP reserved for cooperative gas
const YOUNG_MS = 10 * 60e3;
const STALL_BLOCKS = 300n;
const FLOPSCAN_CACHE_MS = 30 * 60e3;
const MINIMUM_MEMORY_MS = 24 * 3600e3;
const FAUCET_ATTEMPTS = 4;
const CLAIM_SPACING_SECONDS = 60;
const MAX_RETRY_MINUTES = 180;
const RATE_LIMIT_PAUSE_SECONDS = 300;
const MAX_RATE_LIMIT_PAUSE_SECONDS = 900;
const CHAIN_CACHE_MS = 30 * 60e3;
const MAX_FINALITY_LAG = 30n;
const FEE_SAMPLE_BYTES = 400;
const PENDING_STATUSES = ["prepared", "failed", "settling"];
const RECOVERY_CALLS = ["timeout", "expireForceOpen", "finalize"];
const CAP_REASONS = ["agent_daily_cap", "daily_cap", "agent_spend_missing"];
const DEFAULT_PRICE = { flopPerGn: 20000000000n, gnPerToken: 30n };
const UA = `flop-pilot/${VERSION}`;

// Concise, high-signal technical prompts for fast execution & strong G_n density
const PROMPTS = [
  "Compare PBFT, Tendermint, and GRANDPA consensus in 5 concise bullet points covering finality, liveness, and validator scaling.",
  "Explain how on-chain payment channels work for decentralized GPU inference: escrow sizing, cooperative settlement, and timeout refunds in 5 short points.",
  "Summarize KV-cache memory growth, PagedAttention, and continuous batching for LLM inference in 5 clear technical bullet points.",
  "Contrast optimistic rollups and zero-knowledge rollups across finality time, proof overhead, and data availability in 5 concise points.",
  "Explain how Ed25519 keys, did:key identifiers, and Polkadot SS58 addresses relate to each other in 5 short technical bullets.",
  "List 5 practical ways to prevent tail-latency spikes and WebSocket disconnects in distributed RPC gateways.",
];

const BUNDLED_MINERS = [
  { address: "5FNcP6DJeVoxipbzDsv77sHPQQnB93JcRK4yWnA4857pnJhU", endpoint: "https://miner08.95-216-35-23.sslip.io" },
  { address: "5CLZPDADxCbkvpVnYRb4yCQ5KX7VbzCeqnGZyHwruzB4YTjF", endpoint: "https://miner02.95-216-35-23.sslip.io" },
  { address: "5FkEZn3AVi7GMmD9qXqofzhWcjKHhbm2HBqHL3mZBKAbyu5M", endpoint: "https://edge-15.f.tensormesh.app" },
  { address: "5Gn8Qn3BtPfBBjhzB4cCc1VqiRbjSi1Tt2Kc7bFaJKsWeEBe", endpoint: "https://miner.oblikhan.dev" },
  { address: "5C7nvF6TaV6gppn4h3qWrhSUH6HitQotZvNVU7dX3e4FoPHk", endpoint: "https://pc1-flop.a8journey.com" },
  { address: "5CcjwftVMgWxdJV8Bfv5jPpVcuXyLFUgvAxibPnpDDxVjUbx", endpoint: "https://pc2-flop.a8journey.com" },
  { address: "5Cm99adrc7guxVoT6YnC7LxUmmVgPamRsw9nVifRA9NUwDmd", endpoint: "https://m14.floptest.xyz" },
  { address: "5D4tnhPP2VNVQE8Buq8T2Vox8wUTdDG44MAz2A1BFqKtfsgG", endpoint: "https://flop-miner-02.44165165.xyz" },
  { address: "5CSj4fym3Qa6eejsW7DaWNP7xQzjvRkifrvdV7YyYJLMszMD", endpoint: "https://flop-miner-03.44165165.xyz" },
];

// ============================================================================
// 2. PURE HELPERS (MATH, FORMATTING, DID, SCORING, RECOVERY)
// ============================================================================

const stateDir = () => process.env.FLOP_PILOT_HOME || join(homedir(), ".flop-pilot");
const hostOf = (url) => String(url).replace(/^https?:\/\//, "");
const isHomeNode = (url) => /\.ts\.net(?:[:/]|$)/i.test(String(url ?? ""));
const isoNow = () => new Date().toISOString();
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const maxBig = (...xs) => xs.reduce((a, b) => (b > a ? b : a));
const minBig = (...xs) => xs.reduce((a, b) => (b < a ? b : a));

function parseFlop(text, label = "amount") {
  let s = String(text ?? "").trim();
  if (/^\d+,\d+$/.test(s)) s = s.replace(",", ".");
  const m = /^(\d+)(?:\.(\d{1,18}))?$/.exec(s);
  if (!m) throw new Error(`${label}: expected a number like 0.85, got "${s}"`);
  const whole = BigInt(m[1]) * UNIT;
  const frac = m[2] === undefined ? 0n : BigInt(m[2].padEnd(18, "0"));
  return whole + frac;
}

function formatFlop(base, decimals = 4) {
  const v = BigInt(base);
  const sign = v < 0n ? "-" : "";
  const abs = v < 0n ? -v : v;
  const whole = abs / UNIT;
  const frac = (abs % UNIT).toString().padStart(18, "0").slice(0, decimals);
  return `${sign}${whole}.${frac}`;
}

function b58encode(bytes) {
  let zeros = 0;
  while (zeros < bytes.length && bytes[zeros] === 0) zeros++;
  let n = 0n;
  for (const b of bytes) n = n * 256n + BigInt(b);
  let s = "";
  while (n > 0n) {
    s = B58_ALPHABET[Number(n % 58n)] + s;
    n /= 58n;
  }
  return "1".repeat(zeros) + s;
}

function didFromPublicKey(pubKey) {
  if (!pubKey || pubKey.length !== 32) return null;
  const multicodec = new Uint8Array(34);
  multicodec[0] = 0xed;
  multicodec[1] = 0x01;
  multicodec.set(pubKey, 2);
  return "did:key:z" + b58encode(multicodec);
}

function multiplierText(raw) {
  if (typeof raw !== "bigint" || raw < 0n) return "?";
  return `${Number((raw + 5n * 10n ** 16n) / 10n ** 17n) / 10}x`;
}

function extractMinerPairs(text) {
  const found = new Map();
  const add = (address, endpoint) => {
    const url = endpoint.replace(/[).,;'"`\]]+$/, "").replace(/\/+$/, "").toLowerCase();
    if (!SS58_RE.test(address)) return;
    if (/github|flop\.network|flop\.finance|flopscan|flopmesh|githubusercontent|x\.com|twitter/.test(url)) return;
    if (!/^https:\/\/[a-z0-9.-]+(:\d+)?$/.test(url)) return;
    if (!found.has(address)) found.set(address, url);
  };
  const a = /(5[1-9A-HJ-NP-Za-km-z]{47})[^\n]{0,240}?(https:\/\/[A-Za-z0-9.-]+(?::\d+)?)/g;
  const b = /(https:\/\/[A-Za-z0-9.-]+(?::\d+)?)[^\n]{0,240}?(5[1-9A-HJ-NP-Za-km-z]{47})/g;
  let m;
  while ((m = a.exec(text)) !== null) add(m[1], m[2]);
  while ((m = b.exec(text)) !== null) add(m[2], m[1]);
  return [...found].map(([address, endpoint]) => ({ address, endpoint }));
}

function summarizeFlopscan(record, nowMs) {
  const work = record?.work ?? {};
  const sessions = Array.isArray(work.recentSessions) ? work.recentSessions : [];
  const within2h = (s) => nowMs - Number(s.updatedAt) < 2 * 3600e3;
  const paid = sessions.filter((s) => s.paymentStatus === "PAID" && within2h(s));
  const paidEscrows = paid.map((s) => BigInt(s.escrow));
  const minPaid = paidEscrows.length > 0 ? minBig(...paidEscrows) : null;
  const refunded = sessions.filter(
    (s) => s.paymentStatus === "REFUNDED" && within2h(s) && (minPaid === null || BigInt(s.escrow) >= minPaid)
  );
  const lastPaid = paid.length > 0 ? Math.max(...paid.map((s) => Number(s.updatedAt))) : null;
  const stuck = sessions.filter((s) => s.status === "open" && nowMs - Number(s.openedAt) > 30 * 60e3).length;
  return {
    active: record?.isActive === true,
    blacklisted: record?.blacklisted === true,
    lease: record?.calibration?.leaseState ?? null,
    availability: record?.availability ?? null,
    settled: Number(work.settled ?? 0),
    inFlight: Number(work.inFlight ?? 0),
    paid2h: paid.length,
    refunded2h: refunded.length,
    lastPaidMin: lastPaid === null ? null : Math.max(0, Math.round((nowMs - lastPaid) / 60000)),
    minPaidEscrow: minPaid,
    stuck30m: stuck,
    cached: false,
  };
}

function flopscanGate(f, { allowUnproven = false } = {}) {
  // If FLOPScan is offline/unreachable (f === null), do NOT block signed FLOPMesh offers!
  if (f === null) return null;
  if (f.active === false) return "inactive";
  if (f.blacklisted) return "blacklisted";
  if (f.lease !== null && f.lease !== "active") return "no_calibration";
  if (f.availability === "unavailable") return "unavailable";
  if (f.refunded2h > 0 && f.refunded2h >= f.paid2h) return `mostly_refunded:${f.paid2h}/${f.refunded2h}`;
  if (f.paid2h === 0 && !allowUnproven) return "no_recent_paid";
  return null;
}

function exclusionReason(c, options = {}) {
  if (options.skipHomeNodes && isHomeNode(c.endpoint)) return "home_node_skipped";
  if (c.proof?.ok !== true) return c.proof?.reason ?? "no_proof";
  if (c.capacity && c.capacity.fits === false) return c.capacity.reason ?? "no_capacity";
  // Signed FLOPMesh offers are pre-calibrated and ready for cooperative open
  if (!c.hasSignedOffer) {
    const gate = flopscanGate(c.flopscan, options);
    if (gate !== null) return gate;
  }
  if (c.escrow === null) return c.escrowReason ?? "escrow";
  return null;
}

function parseMinimumEscrow(text) {
  const s = String(text ?? "");
  const total = /\((\d+(?:\.\d{1,18})?) FLOP for 1 turn/.exec(s);
  const perTurn = /escrow of at least (\d+(?:\.\d{1,18})?) FLOP/.exec(s);
  const m = total ?? perTurn;
  return m === null ? null : parseFlop(m[1]);
}

function scoreMiner(c) {
  const f = c.flopscan;
  let s = 0;

  // Massive priority for live signed cooperative offers (instant open, zero PendingAck)
  if (c.hasSignedOffer) {
    s += 120;
    if (typeof c.liveRank === "number") {
      // Top idle GPUs in FLOPMesh /live get up to +25 extra points
      s += Math.max(0, 25 - c.liveRank);
    }
    // Prefer lower minEscrow among valid offers so budget stretches across more sessions
    if (typeof c.offerMinEscrow === "bigint" && c.offerMinEscrow > 0n) {
      const escrowTenths = Number(c.offerMinEscrow / (UNIT / 10n));
      s -= Math.min(20, escrowTenths);
    }
  }

  if (f !== null) {
    s += 4 * Math.min(f.paid2h, 5);
    if (f.lastPaidMin !== null && f.lastPaidMin <= 15) s += 12;
    else if (f.lastPaidMin !== null && f.lastPaidMin <= 60) s += 6;
    const done = f.paid2h + (f.refunded2h ?? 0);
    if (done > 0) s -= Math.round((35 * (f.refunded2h ?? 0)) / done);
    if (f.inFlight === 0) s += 6;
    else s -= 3 * f.inFlight;
    s -= 6 * f.stuck30m;
    if (f.cached) s -= 5;
  }

  const lat = c.proof?.latencyMs;
  if (typeof lat === "number") {
    if (lat <= 700) s += 18;
    else if (lat <= 1600) s += 12;
    else if (lat <= 3200) s += 6;
    else if (lat >= 5000) s -= 6;
  }

  if (isHomeNode(c.endpoint)) s -= 15;
  if (c.capacity && c.capacity.cap > 0n) s += Number((c.capacity.free * 10n) / c.capacity.cap);
  return s;
}

function rankCandidates(candidates, options = {}) {
  const ok = [];
  const skipped = [];
  for (const c of candidates) {
    const reason = exclusionReason(c, options);
    if (reason === null) ok.push({ ...c, score: scoreMiner(c) });
    else skipped.push({ ...c, reason });
  }
  const inFlight = (c) => (c.flopscan === null ? 0 : c.flopscan.inFlight);
  const lat = (c) => (typeof c.proof?.latencyMs === "number" ? c.proof.latencyMs : 99999);
  ok.sort((x, y) => y.score - x.score || inFlight(x) - inFlight(y) || lat(x) - lat(y));
  return { ok, skipped };
}

function summarizeSkipReasons(skipped) {
  const counts = new Map();
  for (const s of skipped) {
    const key = String(s.reason || "unknown").split(":")[0];
    counts.set(key, (counts.get(key) || 0) + 1);
  }
  return [...counts.entries()]
    .sort((a, b) => b[1] - a[1])
    .slice(0, 5)
    .map(([k, v]) => `${v} ${k}`)
    .join(", ");
}

function sizeEscrow({ perSession, floor, worstTurn, maxPerSession, remaining, available, minEscrow = 0n, isCooperativeOffer = false }) {
  // Cooperative signed offers (via: "offer") do NOT pay the unconsented force-open floor
  const effectiveFloor = isCooperativeOffer ? 0n : (floor * 102n) / 100n;
  const need = maxBig(perSession, effectiveFloor, worstTurn, minEscrow);
  if (need > maxPerSession) return { escrow: null, need, reason: "escrow_above_cap" };
  if (need > remaining) return { escrow: null, need, reason: "over_budget" };
  if (need > available) return { escrow: null, need, reason: "low_balance" };
  return { escrow: need, need };
}

function recoveryAction({ state, block, end, ackDeadline = null, challengeEnd = null, young = false }) {
  if (state === null) return young ? { action: "wait", until: null } : { action: "done" };
  if (state === "Closed") return { action: "done" };
  if (state === "Open") return block > end ? { action: "timeout" } : { action: "wait", until: end + 1n };
  if (state === "PendingAck") {
    if (ackDeadline === null) return block > end ? { action: "expireForceOpen" } : { action: "wait", until: end + 1n };
    return block > ackDeadline ? { action: "expireForceOpen" } : { action: "wait", until: ackDeadline + 1n };
  }
  if (state === "Settling") {
    if (challengeEnd === null) return { action: "unknown" };
    return block >= challengeEnd ? { action: "finalize" } : { action: "wait", until: challengeEnd };
  }
  return { action: "unknown" };
}

function promptFor(model, prompt) {
  return /qwen3/i.test(model) && !prompt.includes("/no_think") ? `${prompt} /no_think` : prompt;
}

function cleanReply(text) {
  let s = String(text ?? "").replace(/<think>[\s\S]*?<\/think>/g, " ");
  const open = s.indexOf("<think>");
  if (open !== -1) s = s.slice(0, open);
  return s.replace(/\s+/g, " ").trim().replace(/^(?:\/[A-Za-z_]+\s*)+/, "").trim();
}

function nextClaimNonce(nowMs, floor = 0n) {
  const ns = BigInt(Math.floor(nowMs)) * 1000000n;
  return (ns > floor ? ns : floor + 1n).toString();
}

function nonceFloorFrom(text) {
  const m = /greater than (\d{1,19})\b/i.exec(String(text ?? ""));
  return m === null ? null : BigInt(m[1]);
}

function isWsDisconnectError(err) {
  const s = String(err?.message ?? err ?? "").toLowerCase();
  return s.includes("websocket is not connected") || s.includes("disconnected") || s.includes("ws request") || s.includes("connection closed");
}

function chainCachingFetch(inner, ttlMs = CHAIN_CACHE_MS) {
  let hit = null;
  return async (input, init) => {
    const href = typeof input === "string" ? input : input instanceof URL ? input.href : String(input?.url ?? "");
    const method = String(init?.method ?? (typeof input === "object" && input !== null && "method" in input ? input.method : "GET")).toUpperCase();
    let key = null;
    try {
      const u = new URL(href);
      if (method === "GET" && u.hostname.startsWith("faucet.") && u.pathname === "/chain") key = u.origin + u.pathname;
    } catch { /* ignore */ }
    if (key === null) return inner(input, init);
    if (hit !== null && hit.key === key && Date.now() - hit.at < ttlMs) {
      return new Response(hit.body, { status: 200, headers: { "content-type": "application/json" } });
    }
    const res = await inner(input, init);
    if (res.ok) hit = { key, at: Date.now(), body: await res.clone().text() };
    return res;
  };
}

// ============================================================================
// 3. RUNTIME STATE, SSE LOGGING & JOURNAL
// ============================================================================

const SESSION_TOKEN = randomBytes(24).toString("hex");
const sseClients = new Set();

const state = {
  pair: null,
  address: null,
  did: null,
  rpc: RPC_DEFAULT,
  runningTask: null,
  stopRequested: false,
  logs: [],
  lastStatus: null,
  lastMiners: null,
};

function emitLog(message, level = "info") {
  const entry = { ts: new Date().toLocaleTimeString("en-GB", { hour12: false }), level, message: String(message) };
  state.logs.push(entry);
  if (state.logs.length > 350) state.logs.shift();
  const prefix = level === "error" ? "[ERR]" : level === "warn" ? "[WARN]" : level === "ok" ? "[OK]" : "[INFO]";
  console.log(`${entry.ts} ${prefix} ${entry.message}`);
  broadcast("log", entry);
}

function broadcast(event, payload) {
  const data = `event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`;
  for (const res of sseClients) {
    try { res.write(data); } catch { sseClients.delete(res); }
  }
}

function broadcastState() {
  broadcast("state", {
    walletLoaded: !!state.pair,
    address: state.address,
    did: state.did,
    runningTask: state.runningTask,
    stopRequested: state.stopRequested,
    status: state.lastStatus,
  });
}

function openJournal(address) {
  const dir = stateDir();
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const file = join(dir, `journal-${address}.json`);
  const data = existsSync(file)
    ? JSON.parse(readFileSync(file, "utf8"))
    : { version: 1, address, channels: [], faucet: null };
  const save = () => {
    const tmp = `${file}.tmp`;
    writeFileSync(tmp, JSON.stringify(data, null, 2), { mode: 0o600 });
    renameSync(tmp, file);
  };
  const upsert = (entry) => {
    const i = data.channels.findIndex((c) => c.id === entry.id);
    if (i === -1) data.channels.push(entry);
    else data.channels[i] = entry;
    save();
  };
  return { data, save, upsert, file };
}

const pendingEntries = (journal) => journal.data.channels.filter((c) => c.channelId && PENDING_STATUSES.includes(c.status));

function buildAnalytics(channels, nowMs = Date.now()) {
  const list = Array.isArray(channels) ? channels : [];
  const toFlopNum = (big) => Number(big / 10n ** 14n) / 10000;

  const parseTs = (c) => {
    const raw = c.finishedAt || c.closedAt || c.createdAt;
    const t = Date.parse(raw);
    return Number.isFinite(t) ? t : null;
  };

  const makeWindow = (bucketCount, bucketMs, labelFn) => {
    const endMs = nowMs;
    const startMs = endMs - bucketCount * bucketMs;
    const buckets = Array.from({ length: bucketCount }, (_, i) => {
      const bStart = startMs + i * bucketMs;
      return { label: labelFn(new Date(bStart)), spentBig: 0n, sessions: 0 };
    });

    let settledCount = 0;
    let refundedCount = 0;
    let totalBig = 0n;

    for (const c of list) {
      const ts = parseTs(c);
      if (ts === null || ts < startMs || ts > endMs + 60000) continue;
      const idx = Math.min(bucketCount - 1, Math.max(0, Math.floor((ts - startMs) / bucketMs)));
      if (c.status === "settled") {
        let amt = 0n;
        try { amt = BigInt(c.minerPaid || c.escrow || "0"); } catch { amt = 0n; }
        settledCount++;
        totalBig += amt;
        buckets[idx].spentBig += amt;
        buckets[idx].sessions++;
      } else if (c.status === "refunded" || c.status === "failed") {
        refundedCount++;
      }
    }

    return {
      settledCount,
      refundedCount,
      spent: formatFlop(totalBig, 4),
      points: buckets.map((b) => ({
        label: b.label,
        flop: toFlopNum(b.spentBig),
        sessions: b.sessions,
      })),
    };
  };

  const pad = (n) => String(n).padStart(2, "0");
  return {
    "24h": makeWindow(12, 2 * 3600e3, (d) => `${pad(d.getHours())}:00`),
    "7d": makeWindow(7, 24 * 3600e3, (d) => `${pad(d.getMonth() + 1)}/${pad(d.getDate())}`),
    "30d": makeWindow(30, 24 * 3600e3, (d) => `${pad(d.getMonth() + 1)}/${pad(d.getDate())}`),
  };
}

function journalSummary(journal) {
  const settled = journal.data.channels.filter((c) => c.status === "settled");
  const settling = journal.data.channels.filter((c) => c.status === "settling").length;
  const pending = pendingEntries(journal);
  return {
    settled: settled.length,
    settling,
    open: pending.length,
    spent: formatFlop(settled.reduce((s, c) => s + BigInt(c.escrow), 0n), 4),
    pendingList: pending.map((e) => ({
      id: e.id,
      channelId: e.channelId,
      status: e.status,
      host: hostOf(e.endpoint),
      escrow: formatFlop(e.escrow, 4),
      createdAt: e.createdAt,
    })),
    faucetPending: journal.data.faucet ? journal.data.faucet.nonce : null,
    analytics: buildAnalytics(journal.data.channels),
  };
}

// ============================================================================
// 4. NETWORK, LIVE OFFERS, MINERS, FAUCET & CHANNEL ENGINE
// ============================================================================

async function getJson(url, timeoutMs = 12000) {
  const res = await fetch(url, {
    headers: { accept: "application/json", "user-agent": UA },
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (!res.ok) throw Object.assign(new Error(`HTTP ${res.status}`), { status: res.status });
  return res.json();
}

async function readLimited(res, limit) {
  if (!res.body) return "";
  const reader = res.body.getReader();
  const chunks = [];
  let size = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    size += value.byteLength;
    if (size > limit) {
      await reader.cancel().catch(() => {});
      return null;
    }
    chunks.push(Buffer.from(value));
  }
  return Buffer.concat(chunks).toString("utf8");
}

async function mapLimit(items, limit, fn) {
  const out = new Array(items.length);
  let next = 0;
  const worker = async () => {
    while (next < items.length) {
      const i = next++;
      out[i] = await fn(items[i], i);
    }
  };
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker));
  return out;
}

async function connectReadOnly() {
  return sdk.connectFlopApi(state.rpc, undefined, { expectedGenesisHash: TESTNET_GENESIS });
}

async function connectSigner(pair) {
  return sdk.FlopClient.createWithKeypair(state.rpc, pair, { expectedGenesisHash: TESTNET_GENESIS });
}

async function freeBalance(api, address) {
  const acc = await api.query.system.account(address);
  const free = BigInt(acc.data.free.toString());
  const frozen = acc.data.frozen === undefined ? 0n : BigInt(acc.data.frozen.toString());
  return free > frozen ? free - frozen : 0n;
}

async function txFeeNow(api, address) {
  try {
    const info = await api.tx.system.remark(new Uint8Array(FEE_SAMPLE_BYTES)).paymentInfo(address);
    const fee = BigInt(info.partialFee.toString());
    return fee > 0n ? fee : null;
  } catch {
    return null;
  }
}

async function currentFinalizedBlock(api) {
  try {
    const head = await api.rpc.chain.getFinalizedHead();
    const header = await api.rpc.chain.getHeader(head);
    return BigInt(header.number.toString());
  } catch {
    return 0n;
  }
}

/**
 * Fetches live signed cooperative standing offers from FLOPMesh (`/api/session-offers`)
 * plus idle-first queue ordering from `/live`.
 * Using `via: "offer"` against these signed offers prevents `PendingAck` force-open hangs.
 */
async function fetchFlopMeshOffers(currentBlock = 0n) {
  const offersByKey = new Map();
  const liveRankByMiner = new Map();

  // Fetch least-loaded queue order (best-effort)
  try {
    const liveData = await getJson(`${INDEXER_URL}/live`, 8000);
    const list = Array.isArray(liveData?.miners) ? liveData.miners : [];
    list.forEach((m, idx) => {
      if (m?.miner && !liveRankByMiner.has(m.miner)) {
        liveRankByMiner.set(m.miner, idx);
      }
    });
  } catch { /* non-critical */ }

  // Fetch active signed offers with retry for high-latency connections
  let res = null;
  let lastErr = null;
  for (let attempt = 1; attempt <= 2; attempt++) {
    try {
      res = await getJson(`${INDEXER_URL}/api/session-offers?limit=80`, 20000);
      break;
    } catch (err) {
      lastErr = err;
      if (attempt < 2) await sleep(1500);
    }
  }
  if (!res) throw lastErr || new Error("FLOPMesh offer feed unreachable");
  const rows = Array.isArray(res?.data) ? res.data : Array.isArray(res) ? res : [];

  for (const row of rows) {
    const offer = row?.offer ?? row;
    const miner = String(offer?.miner ?? row?.miner ?? "").trim();
    const endpoint = String(row?.endpoint ?? offer?.endpoint ?? "").replace(/\/+$/, "");
    const model = String(row?.model_slug ?? row?.model ?? offer?.model_slug ?? offer?.model ?? "").trim();

    if (!SS58_RE.test(miner)) continue;
    if (!endpoint.startsWith("https://") || !model) continue;

    let minEscrow = 0n;
    let expiry = 0n;
    try { minEscrow = BigInt(offer?.minEscrow ?? row?.minEscrow ?? "0"); } catch { minEscrow = 0n; }
    try { expiry = BigInt(offer?.expiry ?? row?.expiry ?? "0"); } catch { expiry = 0n; }

    // Skip offers that are already expired or about to expire within ~25 blocks (~30s)
    if (currentBlock > 0n && expiry > 0n && expiry <= currentBlock + 25n) continue;

    const key = `${miner}|${model}`;
    const existing = offersByKey.get(key);
    if (!existing || minEscrow < existing.offerMinEscrow || (minEscrow === existing.offerMinEscrow && expiry > existing.offerExpiry)) {
      offersByKey.set(key, {
        address: miner,
        endpoint,
        model,
        hasSignedOffer: true,
        offer,
        offerMinEscrow: minEscrow,
        offerExpiry: expiry,
        liveRank: liveRankByMiner.get(miner) ?? 999,
      });
    }
  }

  return [...offersByKey.values()];
}

async function discoverFromGithub() {
  mkdirSync(stateDir(), { recursive: true, mode: 0o700 });
  const cacheFile = join(stateDir(), "github-miners.json");
  if (existsSync(cacheFile)) {
    try {
      const cache = JSON.parse(readFileSync(cacheFile, "utf8"));
      if (Date.now() - cache.at < 6 * 3600e3) return cache.miners;
    } catch { /* ignore */ }
  }
  let text = "";
  for (const n of GITHUB_ISSUES) {
    const base = `https://api.github.com/repos/flop-labs/network/issues/${n}`;
    const issue = await getJson(base, 8000);
    text += `\n${issue.body ?? ""}`;
    for (let page = 1; page <= 2; page++) {
      const comments = await getJson(`${base}/comments?per_page=100&page=${page}`, 8000);
      for (const c of comments) text += `\n${c.body ?? ""}`;
      if (comments.length < 100) break;
    }
  }
  const miners = extractMinerPairs(text);
  writeFileSync(cacheFile, JSON.stringify({ at: Date.now(), miners }), { mode: 0o600 });
  return miners;
}

async function loadCandidates(api, { offerOnly = true } = {}) {
  const block = api ? await currentFinalizedBlock(api) : 0n;
  try {
    const offers = await fetchFlopMeshOffers(block);
    if (offers.length > 0) {
      emitLog(`Loaded ${offers.length} live signed cooperative offers from FLOPMesh (${INDEXER_URL}).`, "ok");
      return offers;
    }
    emitLog("FLOPMesh returned 0 active signed offers right now.", "warn");
  } catch (err) {
    emitLog(`FLOPMesh offer feed warning (${err.message}).`, "warn");
  }

  // Strict Offer-Only Mode: never fall back to legacy via:force (prevents 22-min PendingAck lockups)
  if (offerOnly) {
    return [];
  }

  let discovered = [];
  try {
    discovered = await discoverFromGithub();
    emitLog(`Loaded ${discovered.length} fallback miner endpoints from GitHub.`);
  } catch (err) {
    emitLog(`GitHub discovery skipped (${err.message}); using bundled miner list.`, "warn");
  }
  const byAddress = new Map();
  for (const m of [...BUNDLED_MINERS, ...discovered]) {
    if (!byAddress.has(m.address)) {
      byAddress.set(m.address, {
        address: m.address,
        endpoint: m.endpoint.replace(/\/+$/, ""),
        hasSignedOffer: false,
      });
    }
  }
  return [...byAddress.values()];
}

async function loadCatalog() {
  const byMiner = new Map();
  try {
    const catalog = await getJson(`${GATEWAY}/v1/models`, 6000);
    for (const model of catalog?.data ?? []) {
      for (const p of model?.["x-flop"]?.price_sources ?? []) {
        try {
          const gnPerToken = maxBig(BigInt(p.gn_per_completion_token ?? 30), BigInt(p.gn_per_prompt_token ?? 30));
          byMiner.set(`${p.miner_address}|${model.id}`, { flopPerGn: parseFlop(p.flop_per_gn), gnPerToken });
        } catch { /* fallback to default */ }
      }
    }
  } catch { /* ignore */ }
  return byMiner;
}

const flopscanCacheFile = () => join(stateDir(), "flopscan-cache.json");
function loadFlopscanCache() {
  try { return JSON.parse(readFileSync(flopscanCacheFile(), "utf8")); } catch { return {}; }
}
function saveFlopscanCache(cache) {
  try {
    mkdirSync(stateDir(), { recursive: true, mode: 0o700 });
    const now = Date.now();
    for (const [k, v] of Object.entries(cache)) if (now - v.at > FLOPSCAN_CACHE_MS) delete cache[k];
    writeFileSync(`${flopscanCacheFile()}.tmp`, JSON.stringify(cache), { mode: 0o600 });
    renameSync(`${flopscanCacheFile()}.tmp`, flopscanCacheFile());
  } catch { /* ignore */ }
}

function slimRecord(r) {
  return {
    isActive: r?.isActive, blacklisted: r?.blacklisted, availability: r?.availability,
    calibration: { leaseState: r?.calibration?.leaseState ?? null },
    work: {
      settled: r?.work?.settled, inFlight: r?.work?.inFlight,
      recentSessions: (r?.work?.recentSessions ?? []).map((x) => ({
        paymentStatus: x.paymentStatus, status: x.status, escrow: x.escrow, openedAt: x.openedAt, updatedAt: x.updatedAt,
      })),
    },
  };
}

async function fetchFlopscan(address, now, cache, breaker) {
  if (!breaker.down) {
    try {
      const record = await getJson(`${FLOPSCAN}/api/miners/${address}`, 3500);
      breaker.failures = 0;
      cache[address] = { at: Date.now(), record: slimRecord(record) };
      return summarizeFlopscan(record, now);
    } catch (err) {
      if (err?.status === 404) { breaker.failures = 0; return null; }
      breaker.failures++;
      if (breaker.failures >= 2) breaker.down = true;
    }
  }
  const hit = cache[address];
  if (hit && Date.now() - hit.at < FLOPSCAN_CACHE_MS) return { ...summarizeFlopscan(hit.record, now), cached: true };
  return null;
}

const minimumsFile = () => join(stateDir(), "miner-minimums.json");
function loadMinimums() {
  try {
    const raw = JSON.parse(readFileSync(minimumsFile(), "utf8"));
    const out = {};
    for (const [address, v] of Object.entries(raw)) if (Date.now() - v.at < MINIMUM_MEMORY_MS) out[address] = BigInt(v.min);
    return out;
  } catch { return {}; }
}
function rememberMinimum(address, min) {
  let raw = {};
  try { raw = JSON.parse(readFileSync(minimumsFile(), "utf8")); } catch { raw = {}; }
  raw[address] = { min: min.toString(), at: Date.now() };
  mkdirSync(stateDir(), { recursive: true, mode: 0o700 });
  writeFileSync(`${minimumsFile()}.tmp`, JSON.stringify(raw, null, 2), { mode: 0o600 });
  renameSync(`${minimumsFile()}.tmp`, minimumsFile());
}

function sameAccount(claimed, miner) {
  try {
    const want = u8aToHex(decodeAddress(miner));
    const s = String(claimed ?? "").trim();
    const got = /^(0x)?[0-9a-fA-F]{64}$/.test(s) ? `0x${s.replace(/^0x/i, "").toLowerCase()}` : u8aToHex(decodeAddress(s));
    return got === want;
  } catch { return false; }
}

async function probeEndpoint(endpoint, miner) {
  const t0 = Date.now();
  let res;
  try {
    res = await fetch(`${endpoint}/session/info-proof`, {
      method: "POST", redirect: "error", signal: AbortSignal.timeout(PROBE_TIMEOUT_MS),
      headers: { "content-type": "application/json", "user-agent": UA },
      body: JSON.stringify({ challenge: randomBytes(32).toString("hex") }),
    });
  } catch (err) {
    return { ok: false, reason: err?.name === "TimeoutError" ? "timeout" : "unreachable" };
  }
  try {
    if (res.status !== 200) {
      await res.body?.cancel?.().catch(() => {});
      return { ok: false, reason: `proof_http:${res.status}` };
    }
    const text = await readLimited(res, 16384);
    if (text === null) return { ok: false, reason: "proof_too_large" };
    const proof = JSON.parse(text);
    const bare = (h) => String(h ?? "").toLowerCase().replace(/^0x/, "");
    if (bare(proof.genesis_hash) !== bare(TESTNET_GENESIS)) return { ok: false, reason: "wrong_network" };
    if (!sameAccount(proof.account_id, miner)) return { ok: false, reason: "endpoint_of_another_account" };
    if (proof.ready !== true) return { ok: false, reason: "not_ready" };
    const model = proof.model_identity?.requested_slug;
    if (typeof model !== "string" || model === "") return { ok: false, reason: "no_model" };
    return { ok: true, model, latencyMs: Date.now() - t0 };
  } catch (err) {
    return { ok: false, reason: err?.name === "TimeoutError" ? "timeout" : "bad_proof" };
  }
}

function chainConstants(api) {
  const cc = api.consts.computeChannel ?? {};
  const big = (v, fallback) => (v === undefined || v === null ? fallback : BigInt(v.toString()));
  const blockMs = big(api.consts.babe?.expectedBlockTime, 1000n);
  const sessionBlocks = (BigInt(SESSION_SECONDS) * 1000n + blockMs - 1n) / blockMs;
  return {
    windowBlocks: minBig(sessionBlocks, big(cc.maxUnconsentedSessionBlocks, sessionBlocks)),
    tariff: big(cc.unconsentedReservationTariff, 0n),
    basePerTurn: big(cc.basePerTurn, 0n),
  };
}

async function evaluateMiners(api, candidates, p) {
  const now = Date.now();
  const consts = chainConstants(api);
  const promptTokens = BigInt(Math.ceil(p.promptChars / 2) + 16);
  const wantModel = typeof p.model === "string" && p.model.trim() ? p.model.trim().toLowerCase() : null;
  const skipHomeNodes = p.skipHomeNodes === true;
  const gateOptions = { allowUnproven: p.allowUnproven === true, skipHomeNodes };
  const minimums = loadMinimums();

  const checked = await mapLimit(candidates, PROBE_CONCURRENCY, async (c) => {
    const out = {
      ...c,
      flopscan: null,
      proof: null,
      capacity: null,
      floor: 0n,
      model: c.model ?? null,
      escrow: null,
      escrowReason: null,
    };
    if (state.stopRequested) {
      out.proof = { ok: false, reason: "stopped" };
      return out;
    }
    if (skipHomeNodes && isHomeNode(c.endpoint)) {
      out.proof = { ok: false, reason: "home_node_skipped" };
      return out;
    }
    if (wantModel && out.model && out.model.toLowerCase() !== wantModel) {
      out.proof = { ok: false, reason: `other_model:${out.model}` };
      return out;
    }

    // Fast pre-filter for signed offers BEFORE network probing so we don't choke slow VPNs on unaffordable miners
    if (c.hasSignedOffer) {
      const preMin = maxBig(c.offerMinEscrow ?? 0n, minimums[c.address] ?? 0n);
      const preSize = sizeEscrow({
        perSession: p.perSession,
        floor: 0n,
        worstTurn: 0n,
        maxPerSession: p.maxPerSession,
        remaining: p.remaining,
        available: p.available,
        minEscrow: preMin,
        isCooperativeOffer: true,
      });
      if (preSize.escrow === null) {
        out.proof = { ok: true, model: out.model, latencyMs: null };
        out.escrow = null;
        out.escrowReason = `${preSize.reason}:${formatFlop(preSize.need, 4)}`;
        return out;
      }
    }

    out.proof = await probeEndpoint(c.endpoint, c.address);
    if (!out.proof.ok) return out;
    out.model = out.proof.model || out.model;
    if (wantModel && out.model.toLowerCase() !== wantModel) {
      out.proof = { ok: false, reason: `other_model:${out.model}` };
      return out;
    }
    try { out.capacity = (await sdk.computeChannel.readMinerCapacity(api, c.address)) ?? null; } catch { out.capacity = null; }
    out.floor = (out.capacity?.rate ?? 0n) * consts.windowBlocks * consts.tariff;
    return out;
  });

  // Only query FLOPScan for non-offer fallback miners; live signed offers are already verified & ready
  const servable = checked.filter((c) => c.proof?.ok === true && c.escrowReason === null && (c.capacity === null || c.capacity.fits !== false));
  const nonOfferServable = servable.filter((c) => !c.hasSignedOffer);
  const cache = loadFlopscanCache();
  const breaker = { failures: 0, down: false };
  if (nonOfferServable.length > 0) {
    await mapLimit(nonOfferServable, 4, async (c) => {
      if (state.stopRequested) return;
      c.flopscan = await fetchFlopscan(c.address, now, cache, breaker);
    });
    saveFlopscanCache(cache);
  }

  for (const c of servable) {
    if (!c.hasSignedOffer && flopscanGate(c.flopscan, gateOptions) !== null) continue;
    const price = p.catalog.get(`${c.address}|${c.model}`) ?? DEFAULT_PRICE;
    const worstTurn = consts.basePerTurn + (promptTokens + BigInt(p.maxTokens)) * price.gnPerToken * price.flopPerGn;
    const minEscrow = c.hasSignedOffer
      ? maxBig(c.offerMinEscrow ?? 0n, minimums[c.address] ?? 0n)
      : maxBig(minimums[c.address] ?? 0n, c.flopscan?.minPaidEscrow ?? 0n);
    const sized = sizeEscrow({
      perSession: p.perSession,
      floor: c.floor,
      worstTurn,
      maxPerSession: p.maxPerSession,
      remaining: p.remaining,
      available: p.available,
      minEscrow,
      isCooperativeOffer: c.hasSignedOffer === true,
    });
    c.escrow = sized.escrow;
    if (sized.escrow === null) c.escrowReason = `${sized.reason}:${formatFlop(sized.need, 4)}`;
  }
  return { ...rankCandidates(checked, gateOptions), flopscanDown: breaker.down };
}

function cheapestAboveCap(ranking) {
  let best = null;
  for (const c of ranking.skipped) {
    if (!c.reason.startsWith("escrow_above_cap:") && !c.reason.startsWith("low_balance:") && !c.reason.startsWith("over_budget:")) continue;
    const need = parseFlop(c.reason.split(":")[1]);
    if (best === null || need < best.need) best = { host: hostOf(c.endpoint), need };
  }
  return best;
}

// ---------- Channel Inspect, Recovery & Finality ----------

async function inspectChannel(api, channelId, { deadlines = true } = {}) {
  const head = await api.rpc.chain.getFinalizedHead();
  const [at, header] = await Promise.all([api.at(head), api.rpc.chain.getHeader(head)]);
  const block = BigInt(header.number.toString());
  const raw = await at.query.computeChannel.channels(channelId);
  if (raw.isNone) return { block, state: null, end: 0n, ackDeadline: null, challengeEnd: null };
  const ch = raw.unwrap();
  const chState = ch.state.type;
  const openedAt = BigInt(ch.openedAt.toString());
  const end = openedAt + BigInt(ch.sla.maxDuration.toString());
  let ackDeadline = null;
  let challengeEnd = null;
  if (chState === "Settling") challengeEnd = BigInt(ch.state.asSettling.challengeEnd.toString());
  if (chState === "PendingAck" && deadlines) {
    try {
      const opened = await api.at(await api.rpc.chain.getBlockHash(openedAt));
      for (const { event } of await opened.query.system.events()) {
        if (event.section === "computeChannel" && event.method === "ForceOpenRequested"
          && event.data.channelId.toHex() === channelId) {
          ackDeadline = BigInt(event.data.ackDeadline.toString());
        }
      }
    } catch { ackDeadline = null; }
  }
  return { block, state: chState, end, ackDeadline, challengeEnd };
}

async function submitRecovery(client, channelId, action) {
  const cc = sdk.computeChannel;
  const chain = new cc.ComputeChannelChainClient(new cc.FlopChainSubmitter(client.api, client.signer, true));
  const id = hexToU8a(channelId);
  if (action === "timeout") return chain.timeout(id);
  if (action === "expireForceOpen") return chain.expireForceOpen(id);
  if (action === "finalize") return chain.finalize(id);
  throw new Error(`No recovery call for ${action}`);
}

async function channelOutcome(entry) {
  for (let attempt = 1; attempt <= 2; attempt++) {
    try {
      // 1) Direct channel lookup (v0.1.16 improvement for faster FLOPScan indexing)
      const direct = await getJson(`${FLOPSCAN}/api/compute-channels/${entry.channelId}`, 4000).catch(() => null);
      if (direct && (direct.paymentStatus === "PAID" || direct.status === "settled")) {
        return { paid: true, minerPaid: direct.minerPaid ?? direct.escrow ?? null };
      }
      // 2) Fallback to miner recent sessions
      const record = await getJson(`${FLOPSCAN}/api/miners/${entry.miner}`, 4000);
      const s = (record?.work?.recentSessions ?? []).find((x) => String(x.channelId).toLowerCase() === entry.channelId.toLowerCase());
      if (!s) return null;
      return { paid: s.paymentStatus === "PAID", minerPaid: s.minerPaid ?? null };
    } catch { if (attempt < 2) await sleep(1000); }
  }
  return null;
}

async function recoverOnce(client, journal, entry, send) {
  const info = await inspectChannel(client.api, entry.channelId);
  if (info.state !== null && !entry.seenOnChain) {
    entry.seenOnChain = true;
    journal.upsert(entry);
  }
  const young = !entry.seenOnChain && Date.now() - Date.parse(entry.createdAt) < YOUNG_MS;
  const plan = recoveryAction({ ...info, young });
  if (plan.action === "done") {
    entry.status = entry.status === "settling" ? "settled" : "closed";
    if (entry.paymentPending && entry.status === "closed") {
      const outcome = await channelOutcome(entry);
      if (outcome?.paid) {
        entry.status = "settled";
        delete entry.outcomeUnknown;
        if (outcome.minerPaid) entry.minerPaid = String(outcome.minerPaid);
        emitLog(`Miner settled payment on-chain (${outcome.minerPaid ? formatFlop(outcome.minerPaid, 4) : "?"} FLOP).`, "ok");
      } else {
        entry.outcomeUnknown = true;
        emitLog("Channel closed with no locked funds; settlement not visible on FLOPScan yet (will auto-recheck on status refresh).", "warn");
      }
    }
    entry.closedAt = isoNow();
    delete entry.intent;
    journal.upsert(entry);
  } else if (send && RECOVERY_CALLS.includes(plan.action)) {
    const r = await submitRecovery(client, entry.channelId, plan.action);
    if (plan.action === "finalize") {
      entry.status = "settled";
      entry.minerPaid = r.minerPaid.toString();
      entry.finalizeTx = String(r.txHash);
      emitLog(`Payment finalized: ${formatFlop(r.minerPaid, 4)} FLOP to miner (tx ${entry.finalizeTx}).`, "ok");
    } else {
      entry.status = "refunded";
      entry.refunded = r.refunded.toString();
      entry.refundTx = String(r.txHash);
      emitLog(`Refunded ${formatFlop(r.refunded, 4)} FLOP (tx ${entry.refundTx}).`, "ok");
    }
    entry.closedAt = isoNow();
    delete entry.intent;
    journal.upsert(entry);
  }
  return { plan, info };
}

async function waitAndRefund(clientRef, journal, entry, maxWaitMs = 45 * 60e3) {
  const stopAt = Date.now() + maxWaitMs;
  let lastNote = -Infinity;
  let errors = 0;
  for (;;) {
    if (state.stopRequested) {
      emitLog("Stop requested. Channel remains safely saved in journal for later recovery.", "warn");
      return entry.status;
    }
    let step = null;
    try {
      step = await recoverOnce(clientRef.current, journal, entry, true);
      errors = 0;
    } catch (err) {
      errors++;
      const msg = String(err?.message ?? err).slice(0, 140);
      emitLog(`RPC error during recovery: ${msg}`, "warn");
      if (isWsDisconnectError(err) && state.pair) {
        emitLog("WebSocket dropped; reconnecting automatically...", "warn");
        try {
          await clientRef.current?.disconnect?.().catch(() => {});
          clientRef.current = await connectSigner(state.pair);
          emitLog("Reconnected to FLOP Testnet RPC.", "ok");
          errors = 0;
          continue;
        } catch (reErr) {
          emitLog(`Reconnect attempt failed: ${String(reErr?.message ?? reErr).slice(0, 120)}`, "warn");
        }
      }
      if (errors >= 6) return entry.status;
    }
    if (step) {
      if (step.plan.action === "done") {
        if (entry.status !== "settled") emitLog("Channel closed; no funds remain locked.", "ok");
        return entry.status;
      }
      if (!PENDING_STATUSES.includes(entry.status)) return entry.status;
      if (step.plan.action !== "wait") return entry.status;
      if (Date.now() - lastNote >= 60e3) {
        if (step.plan.until === null) emitLog("Channel not on-chain yet; watching...");
        else {
          const left = Number(step.plan.until - step.info.block);
          const mins = Math.max(1, Math.ceil((left * BLOCK_SECONDS) / 60));
          emitLog(`Waiting to refund: block ${step.info.block} / ${step.plan.until} (~${mins} min)...`);
        }
        lastNote = Date.now();
      }
    }
    if (Date.now() > stopAt) return entry.status;
    for (let s = 0; s < 20 && !state.stopRequested; s++) await sleep(1000);
  }
}

async function finalityLag(api) {
  const [best, finalizedHash] = await Promise.all([api.rpc.chain.getHeader(), api.rpc.chain.getFinalizedHead()]);
  const finalized = await api.rpc.chain.getHeader(finalizedHash);
  return BigInt(best.number.toString()) - BigInt(finalized.number.toString());
}

async function waitForFinality(api, maxWaitMs = 10 * 60e3) {
  const start = Date.now();
  let lastNote = -Infinity;
  for (;;) {
    if (state.stopRequested) return false;
    const lag = await finalityLag(api).catch(() => null);
    if (lag !== null && lag <= MAX_FINALITY_LAG) return true;
    if (Date.now() - start >= maxWaitMs) {
      emitLog("Network finality stalled for 10 min; aborting to stay safe.", "warn");
      return false;
    }
    if (Date.now() - lastNote >= 90e3) {
      emitLog(`Waiting for chain finality (lag: ${lag ?? "?"} blocks)...`, "warn");
      lastNote = Date.now();
    }
    for (let s = 0; s < 15 && !state.stopRequested; s++) await sleep(1000);
  }
}

// ---------- Faucet Claim Engine ----------

function keepMacAwake() {
  if (process.platform !== "darwin") return null;
  try {
    const child = spawn("/usr/bin/caffeinate", ["-i", "-w", String(process.pid)], { stdio: "ignore" });
    child.on("error", () => {});
    child.unref();
    return child;
  } catch { return null; }
}

function faucetDetail(r) {
  const clean = (x) => (/<!doctype html|<html/i.test(String(x)) ? "Cloudflare HTML" : x);
  const parts = [r.reason, r.error, r.status ? `HTTP ${r.status}` : null,
    r.retryAfterSeconds ? `retry after ${r.retryAfterSeconds}s` : null,
    r.nextEligibleAt ? `next eligible ${r.nextEligibleAt}` : null];
  return parts.filter(Boolean).map((x) => String(clean(x))).join(", ").slice(0, 260) || "-";
}

async function runClaimCore(pair, journal, retryMinutes = 0) {
  let nonce = journal.data.faucet?.nonce ?? nextClaimNonce(Date.now());
  let cachedSigHex = journal.data.faucet?.nonce === nonce ? (journal.data.faucet?.signature ?? null) : null;
  let raised = false;
  let attempt = 1;
  let r;
  const patient = retryMinutes > 0;
  const deadline = Date.now() + retryMinutes * 60e3;
  const caffeinate = patient ? keepMacAwake() : null;

  emitLog(patient
    ? `Requesting faucet grant (Patient Mode + Queue Support: retrying for up to ${retryMinutes} min)...`
    : "Requesting faucet grant (with queue support)...");

  const signReusing = (message) => {
    if (cachedSigHex && journal.data.faucet?.nonce === nonce) {
      return hexToU8a(cachedSigHex);
    }
    const sig = pair.sign(message);
    cachedSigHex = u8aToHex(sig);
    journal.data.faucet = { nonce, signature: cachedSigHex, at: isoNow() };
    journal.save();
    return sig;
  };

  const realFetch = globalThis.fetch;
  globalThis.fetch = chainCachingFetch(realFetch, CHAIN_CACHE_MS);
  try {
    for (;;) {
      if (state.stopRequested) {
        emitLog("Claim stopped by user.", "warn");
        return false;
      }
      journal.data.faucet = { nonce, signature: cachedSigHex, at: isoNow() };
      journal.save();
      r = await sdk.claimTestnetAgentFunds(pair.address, {
        nonce,
        sign: signReusing,
        timeout: 120000,
        retryBusy: true,
      });
      if (r.success === true) break;

      const errText = `${r.error ?? ""} ${r.reason ?? ""}`;
      const isNonceReused = r.status === 409 || r.reason === "nonce_reused" || /nonce already used/i.test(errText);
      if (isNonceReused && !raised) {
        raised = true;
        nonce = nextClaimNonce(Date.now(), nonceFloorFrom(r.error) ?? BigInt(nonce));
        cachedSigHex = null;
        emitLog("Faucet requested a higher nonce; retrying automatically...");
        continue;
      }

      const cap = CAP_REASONS.includes(r.reason) ? r.reason : null;
      const stillPending = r.status === 202 || r.reason === "grant_pending" || /grant still pending|reconcile the original nonce/i.test(errText);
      const blocked = !stillPending && (r.status === 403 || /HTTP 403\b/.test(String(r.error ?? "")));
      if (cap || blocked) break;

      const limited = r.status === 429 || /HTTP 429/.test(errText);
      const capacityFull = !limited && (r.queue === "busy" || /capacity full/i.test(errText));
      const transferFailed = r.reason === "transfer_failed" || /transfer failed/i.test(errText);
      const busy = !limited && !capacityFull && !stillPending && (r.reason === "faucet_busy" || /faucet busy|queue is full/i.test(errText));
      const noAnswer = !limited && !busy && !capacityFull && !stillPending && !transferFailed && r.outcome === "refused" && r.status === undefined;
      const unclear = !limited && !busy && !capacityFull && !stillPending && r.outcome === "unknown";

      let waitSec;
      if (patient) {
        if (!(busy || capacityFull || stillPending || transferFailed || limited || noAnswer || unclear)) break;
        if (limited) {
          waitSec = Math.max(RATE_LIMIT_PAUSE_SECONDS, Number(r.retryAfterSeconds ?? 0));
          if (waitSec > MAX_RATE_LIMIT_PAUSE_SECONDS || Date.now() + waitSec * 1000 > deadline) break;
          emitLog(`Faucet rate-limited (HTTP 429); pausing ${Math.ceil(waitSec / 60)} min (keeping same request)...`, "warn");
        } else {
          waitSec = Math.min(300, Math.max(CLAIM_SPACING_SECONDS, Number(r.retryAfterSeconds ?? 0)));
          if (Date.now() + waitSec * 1000 > deadline) break;
          const leftMin = Math.max(1, Math.round((deadline - Date.now()) / 60e3));
          const tag = stillPending ? "queued/grant pending (reusing same request)"
            : capacityFull ? "capacity full (reusing same request)"
            : transferFailed ? "transfer failed (signing fresh nonce)"
            : "faucet busy";
          emitLog(`Attempt #${attempt}: ${tag}. Retrying in ${waitSec}s (~${leftMin} min left)...`);
        }
      } else {
        const again = busy || capacityFull || stillPending || transferFailed || (unclear && (r.status ?? 0) >= 500);
        if (!again || attempt >= FAUCET_ATTEMPTS) break;
        waitSec = Math.min(120, Math.max(CLAIM_SPACING_SECONDS, Number(r.retryAfterSeconds ?? 0)));
        const tag = stillPending ? "Claim is in faucet queue; re-checking with same request"
          : capacityFull ? "Faucet capacity full; resending same signed request"
          : transferFailed ? "Transfer failed; retrying with a fresh nonce"
          : "Faucet busy; retrying";
        emitLog(`${tag} in ${waitSec}s (${attempt}/${FAUCET_ATTEMPTS})...`);
      }

      for (let s = 0; s < waitSec && !state.stopRequested; s++) await sleep(1000);
      // Only mint a new higher nonce on non-capacity busy or failed transfer; keep exact nonce+sig for capacity full / queued
      if (busy || transferFailed) {
        nonce = nextClaimNonce(Date.now(), BigInt(nonce));
        cachedSigHex = null;
      }
      attempt++;
    }
  } finally {
    globalThis.fetch = realFetch;
    try { caffeinate?.kill(); } catch { /* ignore */ }
  }

  if (r?.success === true) {
    journal.data.faucet = null;
    journal.save();
    emitLog(`Faucet approved: +${r.amount ?? "?"} FLOP (tx ${r.txHash ?? "?"})`, "ok");
    return true;
  }

  const cap = CAP_REASONS.includes(r?.reason) ? r.reason : null;
  if (cap) {
    if (cap !== "daily_cap") { journal.data.faucet = null; journal.save(); }
    if (cap === "agent_spend_missing") {
      emitLog("No grant yet: complete a settled spend (>= 0.5 FLOP) to a miner first, then claim again.", "warn");
    } else if (cap === "daily_cap") {
      emitLog(`Faucet shared daily cap reached. Try again after ${r.nextFreeAt || "later"}.`, "warn");
    } else {
      emitLog(`Wallet 24h limit reached. Next eligible claim: ${r.nextEligibleAt || "in 24h"}.`, "warn");
    }
    return false;
  }

  const stillPendingFinal = r?.status === 202 || r?.reason === "grant_pending" || /grant still pending|reconcile the original nonce/i.test(String(r?.error ?? ""));
  if (stillPendingFinal) {
    emitLog(`Claim is queued in faucet (nonce ${nonce} & signature saved). Run Claim again in a few minutes to collect without double-claiming.`, "warn");
    return false;
  }

  if (r?.status === 403 || /HTTP 403\b/.test(String(r?.error ?? ""))) {
    emitLog("Cloudflare blocked this connection (HTTP 403). Wait a few hours before retrying.", "error");
    return false;
  }

  if (r?.status === 429) {
    emitLog("Rate limited (HTTP 429). Wait 15–30 minutes and try once.", "warn");
    return false;
  }

  if (r?.reason === "faucet_busy" || /faucet busy/i.test(String(r?.error ?? ""))) {
    journal.data.faucet = null;
    journal.save();
    emitLog(`Faucet remained busy after ${attempt} attempts. Enable Patient Mode (180 min) or try later.`, "warn");
    return false;
  }

  if (r?.outcome === "unknown") {
    emitLog(`Faucet outcome unknown (nonce ${nonce} saved). Repeating claim later will never pay twice.`, "warn");
    return false;
  }

  journal.data.faucet = null;
  journal.save();
  emitLog(`Faucet refused: ${faucetDetail(r || {})}`, "error");
  return false;
}

// ============================================================================
// 5. HIGH-LEVEL DASHBOARD TASKS
// ============================================================================

async function refreshWalletStatus() {
  if (!state.pair) throw new Error("No wallet loaded.");
  const client = await connectSigner(state.pair);
  try {
    const journal = openJournal(state.address);
    // Reconcile any previously delayed FLOPScan settlements (v0.1.16 improvement)
    const unknownChannels = journal.data.channels.filter((c) => c.outcomeUnknown && c.channelId);
    for (const entry of unknownChannels) {
      const outcome = await channelOutcome(entry).catch(() => null);
      if (outcome?.paid) {
        entry.status = "settled";
        delete entry.outcomeUnknown;
        if (outcome.minerPaid) entry.minerPaid = String(outcome.minerPaid);
        journal.upsert(entry);
        emitLog(`Delayed settlement confirmed on FLOPScan (${entry.channelId.slice(0, 10)}…, ${outcome.minerPaid ? formatFlop(outcome.minerPaid, 4) : "?"} FLOP).`, "ok");
      }
    }

    const [bal, fee, lag] = await Promise.all([
      freeBalance(client.api, state.address),
      txFeeNow(client.api, state.address),
      finalityLag(client.api).catch(() => null),
    ]);
    const summary = journalSummary(journal);
    state.lastStatus = {
      balance: formatFlop(bal, 4),
      feeTx: fee ? formatFlop(fee, 4) : null,
      feeSession: fee ? formatFlop(fee * 2n, 4) : null,
      finalityLag: lag !== null ? Number(lag) : null,
      ...summary,
      updatedAt: isoNow(),
    };
    broadcastState();
    return state.lastStatus;
  } finally {
    await client.disconnect();
  }
}

async function taskScanMiners({ maxPerSession = "1", perSession = "0.5", maxTokens = DEFAULT_MAX_TOKENS, skipHomeNodes = false, model = "", allowUnproven = false }) {
  emitLog(`Connecting to ${state.rpc} & FLOPMesh to scan live signed offers...`);
  const api = await connectReadOnly();
  try {
    const candidates = await loadCandidates(api, { offerOnly: true });
    emitLog(`Fast-probing affordable offers from ${candidates.length} live signed offers (15s timeout, 6x parallel${skipHomeNodes ? ", skipping .ts.net" : ""})...`);
    const maxCap = parseFlop(maxPerSession, "Max per session");
    const per = parseFlop(perSession, "Per session");
    const tokens = Math.max(32, Math.min(2048, Number(maxTokens) || DEFAULT_MAX_TOKENS));
    const avgPromptChars = Math.round(PROMPTS.reduce((sum, x) => sum + x.length, 0) / PROMPTS.length) + 12;
    const ranking = await evaluateMiners(api, candidates, {
      perSession: per,
      maxPerSession: maxCap,
      remaining: maxCap,
      available: maxCap,
      maxTokens: tokens,
      promptChars: avgPromptChars,
      skipHomeNodes,
      model,
      allowUnproven,
      catalog: await loadCatalog(),
    });

    const cheapest = cheapestAboveCap(ranking);
    const result = {
      ok: ranking.ok.map((c) => ({
        host: hostOf(c.endpoint),
        address: c.address,
        model: c.model,
        latencyMs: c.proof?.latencyMs ?? null,
        paid2h: c.flopscan ? c.flopscan.paid2h : (c.hasSignedOffer ? "Offer" : 0),
        refunded2h: c.flopscan ? c.flopscan.refunded2h : 0,
        inFlight: c.flopscan ? c.flopscan.inFlight : 0,
        escrow: formatFlop(c.escrow, 4),
        score: c.score,
        via: c.hasSignedOffer ? "offer" : "force",
      })),
      skippedCount: ranking.skipped.length,
      cheapestHint: cheapest ? { host: cheapest.host, need: formatFlop(cheapest.need, 4) } : null,
      scannedAt: isoNow(),
    };
    state.lastMiners = result;
    broadcast("miners", result);
    const reasonSummary = summarizeSkipReasons(ranking.skipped);
    emitLog(`Scan complete: ${result.ok.length} ready cooperative offers found (${result.skippedCount} skipped${reasonSummary ? ": " + reasonSummary : ""}).`, result.ok.length > 0 ? "ok" : "warn");
    if (result.ok.length === 0 && result.cheapestHint) {
      emitLog(`Tip: Cheapest active offer (${result.cheapestHint.host}) needs Max Per Session >= ${result.cheapestHint.need} FLOP.`, "warn");
    }
  } finally {
    await api.disconnect();
  }
}

async function taskClaim({ retryMinutes = 180 }) {
  if (!state.pair) throw new Error("Unlock a wallet first.");
  const client = await connectSigner(state.pair);
  try {
    const journal = openJournal(state.address);
    for (const entry of pendingEntries(journal)) {
      try { await recoverOnce(client, journal, entry, true); } catch { /* leave for recover */ }
    }
    const before = await freeBalance(client.api, state.address);
    const mins = Math.min(MAX_RETRY_MINUTES, Math.max(0, Number(retryMinutes) || 0));
    const ok = await runClaimCore(state.pair, journal, mins);
    if (ok) {
      emitLog("Waiting for FLOP to appear in finalized balance...");
      await sdk.waitForAvailableBalance(client.api, state.address, Number(formatFlop(before, 4)) + 0.5, 120000).catch(() => {});
    }
    const after = await freeBalance(client.api, state.address);
    emitLog(`Current available balance: ${formatFlop(after, 4)} FLOP.`, "ok");
  } finally {
    await client.disconnect();
  }
  await refreshWalletStatus().catch(() => {});
}

async function taskRecover({ wait = true }) {
  if (!state.pair) throw new Error("Unlock a wallet first.");
  const clientRef = { current: await connectSigner(state.pair) };
  try {
    const journal = openJournal(state.address);
    const pending = pendingEntries(journal);
    if (pending.length === 0) {
      emitLog("No pending or stuck channels found in your journal.", "ok");
      return;
    }
    emitLog(`Checking ${pending.length} pending channel(s)...`);
    for (const entry of pending) {
      if (state.stopRequested) break;
      emitLog(`Channel ${entry.channelId.slice(0, 14)}… (${entry.status}) on ${hostOf(entry.endpoint)}`);
      if (wait) {
        await waitAndRefund(clientRef, journal, entry);
      } else {
        const { plan } = await recoverOnce(clientRef.current, journal, entry, true);
        emitLog(`Action result: ${plan.action}`);
      }
    }
  } finally {
    await clientRef.current?.disconnect?.().catch(() => {});
  }
  await refreshWalletStatus().catch(() => {});
}

async function runOneDirectSession(client, journal, entry, chosen, prompt, maxTokens) {
  let abortSession;
  const guard = new Promise((_, reject) => {
    abortSession = (reason, extra = {}) => reject(Object.assign(new Error(reason), extra));
  });
  const started = Date.now();
  let lastLogAt = started;
  let busy = false;

  const timer = setInterval(async () => {
    if (state.stopRequested) {
      abortSession("Stopped by user", { stoppedByUser: true, stalled: true });
      return;
    }
    const elapsed = Date.now() - started;
    if (elapsed >= SESSION_WALL_TIMEOUT_MS) {
      abortSession(`Miner did not finish within ${Math.round(SESSION_WALL_TIMEOUT_MS / 60000)} min (anti-stall guard)`, { stalled: true });
      return;
    }
    if (busy || Date.now() - lastLogAt < 20000) return;
    busy = true;
    lastLogAt = Date.now();
    try {
      let chState = "preparing-offer";
      let block = "?";
      if (entry.channelId) {
        const info = await inspectChannel(client.api, entry.channelId, { deadlines: false });
        chState = info.state ?? "not-on-chain";
        block = String(info.block);
        if (info.state !== null) entry.seenOnChain = true;
        if ((info.state === "Open" || info.state === "PendingAck") && info.block > info.end + STALL_BLOCKS) {
          abortSession("Session stalled past refund deadline", { stalled: true });
          return;
        }
      }
      const secs = Math.round(elapsed / 1000);
      emitLog(`  … ${secs}s elapsed | channel: ${chState} (block ${block})`);
    } catch { /* best effort */ } finally { busy = false; }
  }, 2000);
  timer.unref?.();

  // Always use `via: "offer"` for FLOPMesh signed offers (cooperative open, zero PendingAck)
  const viaMode = chosen.hasSignedOffer ? "offer" : "force";
  process.env.FLOP_INDEXER_URL = INDEXER_URL;

  const run = sdk.runDirectSession({
    api: client.api,
    signer: client.signer,
    miner: chosen.address,
    model: chosen.model,
    prompt: promptFor(chosen.model, prompt),
    maxFlop: chosen.escrow,
    maxTokens,
    maxDurationSeconds: SESSION_SECONDS,
    via: viaMode,
    indexerUrl: INDEXER_URL,
    endpoint: chosen.endpoint,
    onPrepared: async (intent) => {
      entry.channelId = intent.channelId;
      entry.status = "prepared";
      entry.intent = intent;
      journal.upsert(entry);
    },
  });
  run.catch(() => {});
  try {
    return await Promise.race([run, guard]);
  } finally {
    clearInterval(timer);
  }
}

async function taskSpend(opts) {
  if (!state.pair) throw new Error("Unlock a wallet first.");
  const budget = parseFlop(opts.budget ?? "0.90", "Budget");
  const perSession = parseFlop(opts.perSession ?? "0.50", "Per session");
  const maxPerSession = parseFlop(opts.maxPerSession ?? "0.90", "Max per session");
  const maxSessions = Math.max(1, Math.min(50, Number(opts.sessions) || 1));
  const maxTokens = Math.max(32, Math.min(2048, Number(opts.maxTokens) || DEFAULT_MAX_TOKENS));
  if (maxTokens > 1024) {
    emitLog(`Note: Max Output Tokens (${maxTokens}) asks for a long reply; the SDK waits at most 60s for a miner reply.`, "warn");
  }
  const skipHomeNodes = opts.skipHomeNodes === true;
  const offerOnly = opts.allowForceFallback !== true;
  const model = typeof opts.model === "string" ? opts.model.trim() : "";
  const autoClaim = opts.autoClaim === true;
  const ignoreFees = opts.ignoreFees === true;
  const allowUnproven = opts.allowUnproven === true;

  emitLog(`Starting strict cooperative farming: budget ${formatFlop(budget, 4)} FLOP, range ${formatFlop(perSession, 4)}–${formatFlop(maxPerSession, 4)} FLOP, max ${maxSessions} sessions, ${maxTokens} tokens (${offerOnly ? "offer-only" : "offer+fallback"}).`);
  const clientRef = { current: await connectSigner(state.pair) };
  try {
    const journal = openJournal(state.address);
    for (const entry of pendingEntries(journal)) {
      try { await recoverOnce(clientRef.current, journal, entry, true); } catch { /* ignore */ }
    }

    let reserve = FEE_RESERVE;
    const feesNow = async () => {
      const fee = await txFeeNow(clientRef.current.api, state.address);
      if (fee === null) return null;
      reserve = maxBig(FEE_RESERVE, 3n * fee);
      return { fee, session: 2n * fee, high: 2n * fee * 4n > maxPerSession };
    };
    const balanceNow = async () => {
      const balance = await freeBalance(clientRef.current.api, state.address);
      return { balance, available: balance > reserve ? balance - reserve : 0n };
    };

    const startBalance = await freeBalance(clientRef.current.api, state.address);
    const fees = await feesNow();
    if (fees) {
      emitLog(`Current network fee: ~${formatFlop(fees.fee, 4)} FLOP/tx (~${formatFlop(fees.session, 4)} FLOP/session).`);
      if (fees.high && !ignoreFees) {
        emitLog("Network fees exceed 25% of session cap. Stopping to save your FLOP (enable 'Ignore high fees' to override).", "warn");
        return;
      }
    }

    const catalog = await loadCatalog();
    const cooldown = new Set();
    let spent = 0n;
    let settled = 0;
    let failed = 0;
    let failStreak = 0;
    let idleRounds = 0;

    for (let n = 1; n <= maxSessions;) {
      if (state.stopRequested) {
        emitLog("Stop requested by user; ending farming loop.", "warn");
        break;
      }
      const remaining = budget - spent;
      if (remaining < perSession) {
        emitLog(`Budget reached: ${formatFlop(spent, 4)} / ${formatFlop(budget, 4)} FLOP.`, "ok");
        break;
      }
      if (n > 1 && !ignoreFees) {
        const nowFee = await feesNow();
        if (nowFee?.high) {
          emitLog(`Network fees spiked (~${formatFlop(nowFee.session, 4)} FLOP/session). Stopping safely.`, "warn");
          break;
        }
      }

      let { balance, available } = await balanceNow();
      if (available < perSession && autoClaim) {
        emitLog("Balance low; attempting automatic faucet claim...");
        if (await runClaimCore(state.pair, journal, 0)) {
          await sdk.waitForAvailableBalance(clientRef.current.api, state.address, Number(formatFlop(balance, 4)) + 0.5, 120000).catch(() => {});
        }
        ({ balance, available } = await balanceNow());
      }
      if (available < perSession) {
        emitLog(`Insufficient balance (${formatFlop(balance, 4)} FLOP). Need ~${formatFlop(perSession + reserve, 4)} FLOP.`, "warn");
        break;
      }

      if (!(await waitForFinality(clientRef.current.api))) break;

      // Refresh live signed offers right before each session so offers are never expired
      const candidates = await loadCandidates(clientRef.current.api, { offerOnly });
      const prompt = PROMPTS[(n - 1) % PROMPTS.length];
      const pool = candidates.filter((c) => !cooldown.has(c.address));
      emitLog(`Evaluating ${pool.length} live signed offers for session #${n}...`);
      const ranking = await evaluateMiners(clientRef.current.api, pool, {
        perSession, maxPerSession, remaining, available, maxTokens, promptChars: prompt.length + 12,
        skipHomeNodes, model, allowUnproven, catalog,
      });

      if (state.stopRequested) {
        emitLog("Stop requested by user.", "warn");
        break;
      }

      const chosen = ranking.ok[0];
      if (!chosen) {
        idleRounds++;
        const cheapest = cheapestAboveCap(ranking);
        const reasonSummary = summarizeSkipReasons(ranking.skipped);
        if (reasonSummary) emitLog(`Skipped offers breakdown: ${reasonSummary}`, "warn");
        if (cheapest) {
          emitLog(`Cheapest live offer right now (${cheapest.host}) asks ${formatFlop(cheapest.need, 4)} FLOP (your available: ${formatFlop(available, 4)} FLOP, cap: ${formatFlop(maxPerSession, 4)} FLOP).`, "warn");
        }
        if (idleRounds > 3) {
          emitLog("No suitable cooperative offer found right now. Stopping safely without locking funds.", "warn");
          break;
        }
        emitLog("Waiting 20s for fresh cooperative offers...", "warn");
        for (let s = 0; s < 20 && !state.stopRequested; s++) await sleep(1000);
        continue;
      }
      idleRounds = 0;

      const latTag = typeof chosen.proof?.latencyMs === "number" ? ` · ${chosen.proof.latencyMs}ms` : "";
      const modeTag = chosen.hasSignedOffer ? "via:offer" : "via:force";
      emitLog(`[Session ${n}/${maxSessions}] ${hostOf(chosen.endpoint)} · ${chosen.model}${latTag} · ${modeTag} · paying ${formatFlop(chosen.escrow, 4)} FLOP`);
      const entry = {
        id: `${Date.now()}-${n}`, channelId: null, miner: chosen.address, endpoint: chosen.endpoint,
        model: chosen.model, escrow: chosen.escrow.toString(), status: "starting", createdAt: isoNow(),
      };

      try {
        const result = await runOneDirectSession(clientRef.current, journal, entry, chosen, prompt, maxTokens);
        entry.channelId ??= u8aToHex(result.channelId);
        entry.seenOnChain = true;
        entry.settleTx = result.settleTx;
        entry.reply = cleanReply(result.reply).slice(0, 300);
        entry.finishedAt = isoNow();
        spent += chosen.escrow;
        settled++;
        failStreak = 0;

        if ("minerPaid" in result.settlement) {
          entry.status = "settled";
          entry.minerPaid = result.settlement.minerPaid.toString();
          delete entry.intent;
          journal.upsert(entry);
          emitLog(`[Session ${n}] Settled! Paid ${formatFlop(result.settlement.minerPaid, 4)} FLOP to miner.`, "ok");
        } else {
          entry.status = "settling";
          entry.challengeEnd = result.settlement.challengeEnd.toString();
          journal.upsert(entry);
          emitLog(`[Session ${n}] Reply verified; payment finalizing at block ${entry.challengeEnd}.`, "ok");
        }
        if (entry.reply) emitLog(`  Reply: "${entry.reply.slice(0, 140)}"`);
      } catch (err) {
        if (err?.code === "FEE_MULTIPLIER_EXCEEDED") {
          emitLog(`Network fee multiplier (${multiplierText(err.multiplierRaw)}) exceeds SDK cap (${multiplierText(err.maxMultiplierRaw)}). Nothing paid. Stopping.`, "warn");
          break;
        }
        failed++;
        failStreak++;
        cooldown.add(chosen.address);
        const msg = String(err?.message ?? err);
        emitLog(`[Session ${n}] Failed: ${msg.slice(0, 220)}`, "error");

        const diag = err?.stalled ? undefined : sdk.getDirectSessionDiagnostics?.(err);
        const causes = [msg, err?.cause?.message, ...(Array.isArray(err?.cause?.errors) ? err.cause.errors.map((e) => e?.message) : [])];
        const named = parseMinimumEscrow(causes.join(" "));
        if (named !== null) {
          rememberMinimum(chosen.address, named);
          emitLog(`Learned miner minimum: ${formatFlop(named, 4)} FLOP (saved for 24h).`);
        }

        const channelId = err?.channelId instanceof Uint8Array ? u8aToHex(err.channelId) : entry.channelId;
        if (channelId) {
          entry.channelId = channelId;
          entry.error = msg.slice(0, 300);
          if (diag) entry.seenOnChain = true;
          const refundedBySdk = diag?.recovery?.outcome === "confirmed"
            && ["TIMED_OUT_REFUNDED", "FORCE_OPEN_EXPIRED"].includes(diag.recovery.code);
          entry.status = refundedBySdk ? "refunded" : "failed";
          if (refundedBySdk) delete entry.intent;
          if (diag?.recovery?.code === "RECONCILIATION_UNKNOWN" || msg.includes("cooperative settlement outcome unknown")) {
            entry.paymentPending = true;
          }
          journal.upsert(entry);
          if (refundedBySdk) emitLog("SDK refunded channel automatically.", "ok");
          else if (!err?.stoppedByUser) await waitAndRefund(clientRef, journal, entry);

          if (entry.status === "settled") {
            failed--; settled++; failStreak = 0; spent += chosen.escrow;
          }
        } else {
          emitLog("Offer rejected before on-chain lock; 0 FLOP locked — trying next miner immediately...", "warn");
        }
        if (err?.stoppedByUser) break;
        if (failStreak >= 4) {
          emitLog("4 consecutive session failures; stopping run to protect your funds.", "error");
          break;
        }
        // Retry same session number on the next ranked miner without incrementing n
        continue;
      }

      n++;
      if (n <= maxSessions && !state.stopRequested) {
        // Fast 2-second pacing between settled sessions
        for (let s = 0; s < 2 && !state.stopRequested; s++) await sleep(1000);
      }
    }

    const endBalance = await freeBalance(clientRef.current.api, state.address).catch(() => startBalance);
    emitLog(`Run summary: ${settled} settled, ${failed} failed | Spent: ${formatFlop(spent, 4)} FLOP | Balance: ${formatFlop(startBalance, 4)} -> ${formatFlop(endBalance, 4)} FLOP.`, "ok");
  } finally {
    await clientRef.current?.disconnect?.().catch(() => {});
  }
  await refreshWalletStatus().catch(() => {});
}

// ============================================================================
// 6. TASK RUNNER & HTTP API SERVER (127.0.0.1 ONLY)
// ============================================================================

function startTask(name, fn) {
  if (state.runningTask) throw new Error(`Another task (${state.runningTask}) is already running.`);
  state.runningTask = name;
  state.stopRequested = false;
  broadcastState();
  (async () => {
    try {
      await fn();
    } catch (err) {
      const msg = String(err?.message ?? err);
      if (err?.code === "RUNTIME_INCOMPATIBLE" || /Unsupported runtime spec version/i.test(msg)) {
        emitLog("FLOP network upgraded its runtime. Please update @flop-labs/sdk and FLOP Pilot.", "error");
      } else {
        emitLog(`Task error (${name}): ${msg}`, "error");
      }
    } finally {
      state.runningTask = null;
      state.stopRequested = false;
      broadcastState();
    }
  })();
}

function readJsonBody(req, limit = 1024 * 512) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on("data", (c) => {
      size += c.length;
      if (size > limit) { reject(new Error("Payload too large")); req.destroy(); return; }
      chunks.push(c);
    });
    req.on("end", () => {
      try { resolve(chunks.length ? JSON.parse(Buffer.concat(chunks).toString("utf8")) : {}); }
      catch { reject(new Error("Invalid JSON body")); }
    });
    req.on("error", reject);
  });
}

function sendJson(res, status, data) {
  res.writeHead(status, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" });
  res.end(JSON.stringify(data));
}

function createServer() {
  return http.createServer(async (req, res) => {
    const url = new URL(req.url, "http://127.0.0.1");

    if (req.method === "GET" && url.pathname === "/") {
      res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
      res.end(DASHBOARD_HTML.replace("__PILOT_TOKEN__", SESSION_TOKEN).replace("__PILOT_VERSION__", VERSION));
      return;
    }

    if (req.method === "GET" && url.pathname === "/api/events") {
      if (url.searchParams.get("token") !== SESSION_TOKEN) return sendJson(res, 403, { error: "Forbidden" });
      res.writeHead(200, {
        "content-type": "text/event-stream",
        "cache-control": "no-cache",
        connection: "keep-alive",
      });
      sseClients.add(res);
      res.write(`event: init\ndata: ${JSON.stringify({
        walletLoaded: !!state.pair,
        address: state.address,
        did: state.did,
        runningTask: state.runningTask,
        status: state.lastStatus,
        miners: state.lastMiners,
        logs: state.logs.slice(-120),
      })}\n\n`);
      req.on("close", () => sseClients.delete(res));
      return;
    }

    if (req.method === "POST") {
      if (req.headers["x-pilot-token"] !== SESSION_TOKEN) return sendJson(res, 403, { error: "Invalid session token" });
      let body;
      try { body = await readJsonBody(req); }
      catch (err) { return sendJson(res, 400, { error: err.message }); }

      try {
        if (url.pathname === "/api/wallet/create") {
          const pass = String(body.password ?? "");
          if (pass.length < 12) return sendJson(res, 400, { error: "Passphrase must be at least 12 characters." });
          const seed = randomBytes(32);
          const keyring = new Keyring({ type: "ed25519", ss58Format: 42 });
          const pair = keyring.addFromSeed(seed);
          const keystore = pair.toJson(pass);
          keystore.meta = { ...keystore.meta, name: `FLOP Pilot ${pair.address.slice(0, 8)}` };
          state.pair = pair;
          state.address = pair.address;
          state.did = didFromPublicKey(pair.publicKey);
          state.lastStatus = null;
          emitLog(`Created new Ed25519 identity: ${state.address}`, "ok");
          broadcastState();
          refreshWalletStatus().catch(() => {});
          return sendJson(res, 200, {
            address: state.address,
            did: state.did,
            filename: `flop-wallet-${state.address.slice(0, 10)}.json`,
            keystore,
          });
        }

        if (url.pathname === "/api/wallet/load") {
          const pass = String(body.password ?? "");
          const ks = body.keystore;
          if (!ks || typeof ks !== "object" || !ks.encoded || !ks.encoding) {
            return sendJson(res, 400, { error: "Invalid wallet file. Upload a flop-wallet-*.json (Polkadot JSON v3) file." });
          }
          const keyring = new Keyring({ ss58Format: 42 });
          const pair = keyring.addFromJson(ks);
          try { pair.unlock(pass); }
          catch { return sendJson(res, 400, { error: "Wrong passphrase or corrupted keystore file." }); }
          state.pair = pair;
          state.address = pair.address;
          state.did = pair.type === "ed25519" ? didFromPublicKey(pair.publicKey) : null;
          state.lastStatus = null;
          emitLog(`Wallet unlocked locally: ${state.address}`, "ok");
          broadcastState();
          refreshWalletStatus().catch((e) => emitLog(`Status fetch warning: ${e.message}`, "warn"));
          return sendJson(res, 200, { address: state.address, did: state.did });
        }

        if (url.pathname === "/api/wallet/logout") {
          if (state.runningTask) return sendJson(res, 409, { error: "Stop the running task before signing out." });
          state.pair = null;
          state.address = null;
          state.did = null;
          state.lastStatus = null;
          emitLog("Wallet cleared from memory.");
          broadcastState();
          return sendJson(res, 200, { ok: true });
        }

        if (url.pathname === "/api/status") {
          const st = await refreshWalletStatus();
          return sendJson(res, 200, st);
        }

        if (url.pathname === "/api/miners") {
          startTask("miners", () => taskScanMiners(body));
          return sendJson(res, 202, { ok: true });
        }

        if (url.pathname === "/api/claim") {
          startTask("claim", () => taskClaim(body));
          return sendJson(res, 202, { ok: true });
        }

        if (url.pathname === "/api/spend") {
          startTask("spend", () => taskSpend(body));
          return sendJson(res, 202, { ok: true });
        }

        if (url.pathname === "/api/recover") {
          startTask("recover", () => taskRecover(body));
          return sendJson(res, 202, { ok: true });
        }

        if (url.pathname === "/api/stop") {
          if (!state.runningTask) return sendJson(res, 200, { ok: true });
          state.stopRequested = true;
          emitLog(`Stop signal sent to "${state.runningTask}" task...`, "warn");
          broadcastState();
          return sendJson(res, 200, { ok: true });
        }

        return sendJson(res, 404, { error: "Not found" });
      } catch (err) {
        return sendJson(res, 500, { error: err?.message || String(err) });
      }
    }

    sendJson(res, 404, { error: "Not found" });
  });
}

// ============================================================================
// 7. EMBEDDED MODERN WEB DASHBOARD
// ============================================================================

const DASHBOARD_HTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>FLOP Pilot — Cooperative Offer Edition</title>
<style>
  :root {
    --bg: #0b0e14;
    --surface: #131823;
    --surface-2: #1a2130;
    --border: #263044;
    --text: #edf2f7;
    --muted: #8b9bb4;
    --primary: #4f7cff;
    --green: #22c55e;
    --green-bg: rgba(34, 197, 94, 0.12);
    --amber: #f59e0b;
    --amber-bg: rgba(245, 158, 11, 0.12);
    --red: #ef4444;
    --red-bg: rgba(239, 68, 68, 0.12);
    --radius: 12px;
    --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    --sans: system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  }
  * { box-sizing: border-box; }
  body { margin: 0; background: var(--bg); color: var(--text); font-family: var(--sans); font-size: 14.5px; line-height: 1.5; }
  .container { max-width: 1120px; margin: 0 auto; padding: 24px 20px 60px; }
  header { display: flex; align-items: center; justify-content: space-between; gap: 16px; flex-wrap: wrap; padding-bottom: 20px; border-bottom: 1px solid var(--border); margin-bottom: 24px; }
  .brand { display: flex; align-items: center; gap: 12px; }
  .logo {
    width: 40px; height: 40px; border-radius: 10px;
    background: #000; border: 1px solid rgba(16, 184, 220, 0.45);
    display: grid; place-items: center; overflow: hidden; flex-shrink: 0;
  }
  .brand h1 { margin: 0; font-size: 20px; letter-spacing: -0.02em; }
  .brand p { margin: 0; font-size: 12.5px; color: var(--muted); }
  .pill { display: inline-flex; align-items: center; gap: 6px; padding: 5px 11px; border-radius: 999px; font-size: 12px; font-weight: 600; background: var(--surface-2); border: 1px solid var(--border); color: var(--muted); }
  .pill.ok { background: var(--green-bg); color: var(--green); border-color: rgba(34,197,94,.3); }
  .pill.busy { background: var(--amber-bg); color: var(--amber); border-color: rgba(245,158,11,.3); }
  .dot { width: 8px; height: 8px; border-radius: 50%; background: currentColor; }
  .stats-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: 14px; margin-bottom: 22px; }
  .stat { background: var(--surface); border: 1px solid var(--border); border-radius: var(--radius); padding: 16px; }
  .stat-label { font-size: 12px; color: var(--muted); text-transform: uppercase; letter-spacing: .06em; }
  .stat-val { font-size: 24px; font-weight: 700; margin-top: 4px; font-family: var(--mono); }
  .stat-sub { font-size: 12px; color: var(--muted); margin-top: 4px; }
  .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 18px; }
  @media (max-width: 860px) { .grid { grid-template-columns: 1fr; } }
  .card { background: var(--surface); border: 1px solid var(--border); border-radius: var(--radius); padding: 20px; display: flex; flex-direction: column; gap: 14px; }
  .card.full { grid-column: 1 / -1; }
  .card-head { display: flex; align-items: center; justify-content: space-between; gap: 10px; }
  .card h2 { margin: 0; font-size: 16.5px; font-weight: 700; }
  .desc { margin: 0; font-size: 13px; color: var(--muted); }
  .tabs { display: flex; gap: 8px; border-bottom: 1px solid var(--border); padding-bottom: 10px; }
  .tab { background: transparent; border: 1px solid transparent; color: var(--muted); padding: 6px 12px; border-radius: 8px; cursor: pointer; font-weight: 600; font-size: 13px; }
  .tab.active { background: var(--surface-2); color: var(--text); border-color: var(--border); }
  label { display: block; font-size: 12px; color: var(--muted); margin-bottom: 5px; font-weight: 600; }
  input[type="text"], input[type="password"], input[type="number"] { width: 100%; background: var(--bg); color: var(--text); border: 1px solid var(--border); border-radius: 8px; padding: 9px 11px; font-family: var(--mono); font-size: 13px; }
  input:focus { outline: 2px solid var(--primary); border-color: var(--primary); }
  .row { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }
  @media (max-width: 520px) { .row { grid-template-columns: 1fr; } }
  .btn { display: inline-flex; align-items: center; justify-content: center; gap: 8px; padding: 9px 15px; border-radius: 8px; border: 1px solid var(--border); background: var(--surface-2); color: var(--text); font-weight: 600; font-size: 13.5px; cursor: pointer; transition: .15s ease; }
  .btn:hover:not(:disabled) { filter: brightness(1.12); }
  .btn:disabled { opacity: 0.45; cursor: not-allowed; }
  .btn.primary { background: var(--primary); border-color: var(--primary); color: #fff; }
  .btn.green { background: var(--green); border-color: var(--green); color: #052e16; }
  .btn.danger { background: var(--red-bg); border-color: rgba(239,68,68,.4); color: #fca5a5; }
  .btn.sm { padding: 5px 10px; font-size: 12px; }
  .btns { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
  .preset-bar { display: flex; flex-wrap: wrap; gap: 6px; }
  .preset { background: var(--bg); border: 1px solid var(--border); color: var(--muted); padding: 5px 10px; border-radius: 6px; font-size: 12px; cursor: pointer; }
  .preset:hover { border-color: var(--primary); color: var(--text); }
  .check { display: flex; align-items: center; gap: 8px; font-size: 13px; color: var(--text); cursor: pointer; }
  .check input { width: 15px; height: 15px; accent-color: var(--primary); }
  .banner { padding: 10px 12px; border-radius: 8px; font-size: 13px; background: var(--surface-2); border-left: 3px solid var(--primary); }
  .banner.ok { background: var(--green-bg); border-color: var(--green); color: #bbf7d0; }
  .banner.warn { background: var(--amber-bg); border-color: var(--amber); color: #fde68a; }
  .banner.err { background: var(--red-bg); border-color: var(--red); color: #fecaca; }
  .mono-box { background: var(--bg); border: 1px solid var(--border); border-radius: 8px; padding: 10px 12px; font-family: var(--mono); font-size: 12.5px; word-break: break-all; display: flex; align-items: center; justify-content: space-between; gap: 10px; }
  .console { background: #07090d; border: 1px solid var(--border); border-radius: 10px; padding: 12px; height: 290px; overflow-y: auto; font-family: var(--mono); font-size: 12.5px; line-height: 1.55; }
  .log-line { display: flex; gap: 10px; }
  .log-ts { color: #54637a; user-select: none; flex-shrink: 0; }
  .log-ok { color: #4ade80; }
  .log-warn { color: #fbbf24; }
  .log-error { color: #f87171; }
  .log-info { color: #cbd5e1; }
  table { width: 100%; border-collapse: collapse; font-size: 12.5px; }
  th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid var(--border); }
  th { color: var(--muted); font-weight: 600; font-size: 11.5px; text-transform: uppercase; }
  td.mono { font-family: var(--mono); }
  .hidden { display: none !important; }
  .dropzone {
    border: 1.5px dashed var(--border); border-radius: 10px; padding: 14px;
    text-align: center; cursor: pointer; background: var(--bg); color: var(--muted); font-size: 13px;
  }
  .dropzone:hover { border-color: var(--primary); color: var(--text); }
  .perf-summary { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 10px; }
  .perf-box { background: var(--bg); border: 1px solid var(--border); border-radius: 10px; padding: 11px 13px; }
  .perf-box .lbl { font-size: 11px; color: var(--muted); text-transform: uppercase; letter-spacing: .05em; }
  .perf-box .val { font-size: 19px; font-weight: 700; font-family: var(--mono); margin-top: 3px; }
  .chart-wrap { background: #07090d; border: 1px solid var(--border); border-radius: 10px; padding: 12px 12px 8px; position: relative; }
  .chart-readout { font-family: var(--mono); font-size: 12px; color: var(--muted); min-height: 18px; margin-bottom: 6px; display: flex; justify-content: space-between; gap: 8px; flex-wrap: wrap; }
  .chart-svg { width: 100%; height: 195px; display: block; overflow: visible; }
  .chart-dot { cursor: pointer; transition: r .12s ease; }
  .chart-dot:hover { r: 6; }
  footer {
    margin-top: 28px; padding-top: 18px; border-top: 1px solid var(--border);
    display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
    gap: 10px; font-size: 12px; color: var(--muted);
  }
  footer a { color: var(--text); text-decoration: none; font-weight: 600; }
  footer a:hover { color: var(--primary); text-decoration: underline; }
</style>
</head>
<body>
<div class="container">
  <header>
    <div class="brand">
      <div class="logo">
        <svg width="32" height="32" viewBox="0 0 100 100" fill="none" xmlns="http://www.w3.org/2000/svg" aria-label="FLOP Logo">
          <rect width="100" height="100" fill="#000000"/>
          <polygon points="30,10 70,10 90,30 90,70 70,90 30,90 10,70 10,30" fill="#10B8DC"/>
          <line x1="30" y1="10" x2="30" y2="90" stroke="#000000" stroke-width="2.6"/>
          <line x1="50" y1="10" x2="50" y2="90" stroke="#000000" stroke-width="2.6"/>
          <line x1="70" y1="10" x2="70" y2="90" stroke="#000000" stroke-width="2.6"/>
          <line x1="10" y1="30" x2="90" y2="30" stroke="#000000" stroke-width="2.6"/>
          <line x1="10" y1="50" x2="90" y2="50" stroke="#000000" stroke-width="2.6"/>
          <line x1="10" y1="70" x2="90" y2="70" stroke="#000000" stroke-width="2.6"/>
          <rect x="37" y="37" width="26" height="26" rx="5" fill="#000000"/>
          <line x1="41" y1="59" x2="17" y2="83" stroke="#000000" stroke-width="5.5" stroke-linecap="round"/>
        </svg>
      </div>
      <div>
        <h1>FLOP Pilot <span style="font-size:12px;color:#4ade80;font-weight:600">v__PILOT_VERSION__ Cooperative Offer</span></h1>
        <p>Local-only FLOP Testnet Agent · Direct FLOPMesh Signed Offers (Zero PendingAck)</p>
      </div>
    </div>
    <div class="btns">
      <span id="status-pill" class="pill"><span class="dot"></span><span id="status-text">Idle</span></span>
      <button id="btn-stop" class="btn danger sm hidden">Stop Task</button>
    </div>
  </header>

  <div class="stats-grid">
    <div class="stat">
      <div class="stat-label">Available Balance</div>
      <div class="stat-val" id="st-balance">—</div>
      <div class="stat-sub">FLOP Testnet (spendable)</div>
    </div>
    <div class="stat">
      <div class="stat-label">Network Fee</div>
      <div class="stat-val" id="st-fee">—</div>
      <div class="stat-sub" id="st-fee-sub">Estimated per session</div>
    </div>
    <div class="stat">
      <div class="stat-label">Completed Sessions</div>
      <div class="stat-val" id="st-settled">0</div>
      <div class="stat-sub" id="st-spent">Total spent: 0.0000 FLOP</div>
    </div>
    <div class="stat">
      <div class="stat-label">Pending Channels</div>
      <div class="stat-val" id="st-pending">0</div>
      <div class="stat-sub">Auto-journaled for safe recovery</div>
    </div>
  </div>

  <div class="grid">
    <div class="card full" id="wallet-card">
      <div class="card-head">
        <h2>1. Wallet & Identity</h2>
        <div class="btns">
          <button id="btn-refresh" class="btn sm hidden">Refresh Status</button>
          <button id="btn-logout" class="btn danger sm hidden">Sign Out</button>
        </div>
      </div>

      <div id="wallet-unlocked" class="hidden">
        <div class="row">
          <div>
            <label>FLOP Address (SS58)</label>
            <div class="mono-box"><span id="w-addr"></span><button class="btn sm" onclick="copyText('w-addr', this)">Copy</button></div>
          </div>
          <div id="w-did-wrap">
            <label>Technocore DID (did:key)</label>
            <div class="mono-box"><span id="w-did"></span><button class="btn sm" onclick="copyText('w-did', this)">Copy</button></div>
          </div>
        </div>
        <div id="w-new-backup" class="banner ok hidden" style="margin-top:12px"></div>
      </div>

      <div id="wallet-locked">
        <div class="tabs">
          <button class="tab active" id="tab-load" onclick="switchWalletTab('load')">Load Existing Wallet</button>
          <button class="tab" id="tab-create" onclick="switchWalletTab('create')">Create New Wallet / DID</button>
        </div>

        <div id="pane-load" style="margin-top:12px">
          <p class="desc" style="margin-bottom:10px">Upload your <code>flop-wallet-*.json</code> from DID Studio, Talisman, SubWallet, or Polkadot.js.</p>
          <div class="dropzone" id="dropzone" onclick="document.getElementById('file-input').click()">
            <span id="file-label">Click to select <strong>flop-wallet-*.json</strong> (or drag & drop here)</span>
            <input type="file" id="file-input" accept=".json,application/json" class="hidden">
          </div>
          <div class="row" style="margin-top:12px; align-items:end">
            <div>
              <label for="load-pass">Wallet Passphrase</label>
              <input type="password" id="load-pass" placeholder="Enter your DID / wallet password">
            </div>
            <div>
              <button id="btn-load-wallet" class="btn primary" style="width:100%">Unlock Wallet</button>
            </div>
          </div>
        </div>

        <div id="pane-create" class="hidden" style="margin-top:12px">
          <p class="desc" style="margin-bottom:10px">Generates a brand-new Ed25519 key locally and downloads an encrypted <code>flop-wallet-*.json</code> keystore. Keep this file and passphrase safe — there is no recovery.</p>
          <div class="row">
            <div>
              <label for="new-pass1">Passphrase (12+ characters)</label>
              <input type="password" id="new-pass1" placeholder="At least 12 characters">
            </div>
            <div>
              <label for="new-pass2">Repeat Passphrase</label>
              <input type="password" id="new-pass2" placeholder="Repeat passphrase">
            </div>
          </div>
          <div style="margin-top:12px">
            <button id="btn-create-wallet" class="btn green">Create Identity & Download Wallet JSON</button>
          </div>
        </div>
        <div id="wallet-msg" class="banner err hidden" style="margin-top:10px"></div>
      </div>
    </div>

    <div class="card">
      <div class="card-head">
        <h2>2. Claim Free Testnet FLOP</h2>
      </div>
      <p class="desc">First claim gives <strong>1 FLOP</strong>. Every 24 hours after a settled spend (&ge; 0.5 FLOP) to a miner, you can claim <strong>10 FLOP</strong>.</p>
      <div class="row">
        <div>
          <label for="claim-retry">Retry Duration (minutes, 0–180)</label>
          <input type="number" id="claim-retry" value="180" min="0" max="180">
        </div>
        <div style="display:flex;align-items:end">
          <button id="btn-claim" class="btn primary" style="width:100%" disabled>Claim from Faucet</button>
        </div>
      </div>
      <div class="banner">
        <strong>Patient Mode:</strong> When set to <code>180</code>, FLOP Pilot retries once per minute if the faucet queue is busy and stops automatically once FLOP arrives.
      </div>
    </div>

    <div class="card">
      <div class="card-head">
        <h2>3. Farm Inference (Cooperative Offers)</h2>
      </div>
      <p class="desc">Uses live signed offers (<code>via: "offer"</code>) from FLOPMesh for instant channel open &amp; fast voucher settlement. Never uses stuck force-opens.</p>
      <div class="preset-bar">
        <button class="preset" onclick="applyPreset(0.90, 0.50, 0.90, 1, 64)">Day 1 Unlock (0.90 FLOP)</button>
        <button class="preset" onclick="applyPreset(9.60, 0.50, 1.20, 12, 128)">Daily 10 FLOP Turbo</button>
        <button class="preset" onclick="applyPreset(9.60, 0.80, 2.00, 10, 256)">High-Compute G_n Boost</button>
      </div>
      <div class="row">
        <div>
          <label for="sp-budget">Total Budget (FLOP)</label>
          <input type="text" id="sp-budget" value="0.90">
        </div>
        <div>
          <label for="sp-sessions">Max Sessions</label>
          <input type="number" id="sp-sessions" value="1" min="1" max="50">
        </div>
      </div>
      <div class="row">
        <div>
          <label for="sp-per">Min Per Session (FLOP)</label>
          <input type="text" id="sp-per" value="0.50">
        </div>
        <div>
          <label for="sp-max">Max Per Session Cap (FLOP)</label>
          <input type="text" id="sp-max" value="0.90">
        </div>
      </div>
      <div>
        <label for="sp-tokens">Max Output Tokens (32–128 = Fastest Settlement, 32–2048)</label>
        <input type="number" id="sp-tokens" value="64" min="32" max="2048" step="32">
      </div>
      <div style="display:flex;gap:14px;flex-wrap:wrap">
        <label class="check"><input type="checkbox" id="sp-skiphome"> Skip home nodes (.ts.net)</label>
        <label class="check"><input type="checkbox" id="sp-autoclaim"> Auto-claim if low</label>
        <label class="check"><input type="checkbox" id="sp-ignorefees"> Ignore high fee warning</label>
      </div>
      <button id="btn-spend" class="btn green" disabled>Start Cooperative Farming</button>
    </div>

    <div class="card">
      <div class="card-head">
        <h2>4. Live Signed Offers Scanner</h2>
        <button id="btn-miners" class="btn sm">Scan Offers (Free)</button>
      </div>
      <p class="desc">Fetches active signed cooperative offers from FLOPMesh and tests live endpoint latency without spending anything.</p>
      <div id="miners-hint" class="banner warn hidden"></div>
      <div style="overflow-x:auto">
        <table>
          <thead><tr><th>Miner</th><th>Model</th><th>Ping</th><th>Mode</th><th>Escrow</th><th>Score</th></tr></thead>
          <tbody id="miners-body">
            <tr><td colspan="6" style="color:var(--muted);text-align:center">Click "Scan Offers" to inspect active cooperative offers.</td></tr>
          </tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <div class="card-head">
        <h2>5. Stuck Channel Recovery</h2>
        <button id="btn-recover" class="btn sm" disabled>Recover & Wait</button>
      </div>
      <p class="desc">Every channel is journaled before opening. Auto-reconnects WebSocket if the RPC drops during recovery.</p>
      <div style="overflow-x:auto">
        <table>
          <thead><tr><th>Channel</th><th>Miner</th><th>Status</th><th>Escrow</th></tr></thead>
          <tbody id="pending-body">
            <tr><td colspan="4" style="color:var(--muted);text-align:center">No pending channels.</td></tr>
          </tbody>
        </table>
      </div>
    </div>

    <div class="card full" id="perf-card">
      <div class="card-head" style="flex-wrap:wrap">
        <div>
          <h2>6. Performance Report &amp; Spend Chart</h2>
          <p class="desc" style="margin-top:2px">100% local analytics computed from your on-disk wallet journal (no external chart scripts).</p>
        </div>
        <div class="btns">
          <button class="tab active" id="pf-24h" onclick="setPerfRange('24h')">Daily (24H)</button>
          <button class="tab" id="pf-7d" onclick="setPerfRange('7d')">Weekly (7D)</button>
          <button class="tab" id="pf-30d" onclick="setPerfRange('30d')">Monthly (30D)</button>
        </div>
      </div>
      <div class="perf-summary">
        <div class="perf-box">
          <div class="lbl">Settled Spend</div>
          <div class="val" id="pf-spent" style="color:#4ade80">0.0000 FLOP</div>
        </div>
        <div class="perf-box">
          <div class="lbl">Settled Sessions</div>
          <div class="val" id="pf-settled">0</div>
        </div>
        <div class="perf-box">
          <div class="lbl">Refunded / Failed</div>
          <div class="val" id="pf-refunded" style="color:#fbbf24">0</div>
        </div>
      </div>
      <div class="chart-wrap">
        <div class="chart-readout">
          <span id="pf-range-label">Last 24 Hours · Settled FLOP Spend</span>
          <span id="pf-hover" style="color:#4ade80">Hover over points to inspect</span>
        </div>
        <div id="pf-chart"></div>
      </div>
    </div>

    <div class="card full">
      <div class="card-head">
        <h2>Live Activity Log</h2>
        <div class="btns">
          <button class="btn sm" onclick="clearLogs()">Clear</button>
        </div>
      </div>
      <div class="console" id="console"></div>
    </div>
  </div>

  <footer>
    <span>FLOP Pilot v__PILOT_VERSION__ · Keys stay 100% on your machine · Cooperative Offer Mode</span>
    <a href="https://flop.finance/official/" target="_blank" rel="noopener" style="color:#4ade80;text-decoration:underline">Official FLOP Links</a>
  </footer>
</div>

<script>
const TOKEN = "__PILOT_TOKEN__";
let selectedKeystore = null;
let walletLoaded = false;
let runningTask = null;
let perfAnalytics = null;
let perfRange = "24h";

const $ = (id) => document.getElementById(id);
const escHtml = (s) => String(s ?? "").replace(/[&<>"']/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch]));

function switchWalletTab(tab) {
  $("tab-load").classList.toggle("active", tab === "load");
  $("tab-create").classList.toggle("active", tab === "create");
  $("pane-load").classList.toggle("hidden", tab !== "load");
  $("pane-create").classList.toggle("hidden", tab !== "create");
  $("wallet-msg").classList.add("hidden");
}

function showWalletError(msg) {
  const el = $("wallet-msg");
  el.textContent = msg;
  el.classList.remove("hidden");
}

function applyPreset(budget, per, max, sessions, tokens) {
  $("sp-budget").value = String(budget);
  $("sp-per").value = String(per);
  $("sp-max").value = String(max);
  $("sp-sessions").value = String(sessions);
  if (tokens) $("sp-tokens").value = String(tokens);
}

async function copyText(id, btn) {
  const text = $(id).textContent;
  await navigator.clipboard.writeText(text);
  const old = btn.textContent;
  btn.textContent = "Copied!";
  setTimeout(() => (btn.textContent = old), 1200);
}

async function api(path, body = {}) {
  const res = await fetch(path, {
    method: "POST",
    headers: { "content-type": "application/json", "x-pilot-token": TOKEN },
    body: JSON.stringify(body),
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.error || "Request failed");
  return data;
}

function appendLog(entry) {
  const box = $("console");
  const div = document.createElement("div");
  div.className = "log-line";
  div.innerHTML = '<span class="log-ts"></span><span class="log-' + entry.level + '"></span>';
  div.children[0].textContent = entry.ts;
  div.children[1].textContent = entry.message;
  box.appendChild(div);
  box.scrollTop = box.scrollHeight;
}

function clearLogs() { $("console").innerHTML = ""; }

function setPerfRange(r) {
  perfRange = r;
  ["24h", "7d", "30d"].forEach((k) => {
    const btn = $("pf-" + k);
    if (btn) btn.classList.toggle("active", k === r);
  });
  renderPerf();
}

function renderSvgLineChart(container, points, hoverEl) {
  container.textContent = "";
  const W = 720, H = 195, padL = 48, padR = 16, padT = 16, padB = 28;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;

  if (!Array.isArray(points) || points.length === 0) {
    const empty = document.createElement("div");
    empty.style.cssText = "text-align:center;color:var(--muted);padding:68px 10px;font-size:13px";
    empty.textContent = "Unlock your wallet to view performance data.";
    container.appendChild(empty);
    return;
  }

  const maxVal = Math.max(0.5, ...points.map((p) => Number(p.flop) || 0));
  const niceMax = Math.ceil(maxVal * 10) / 10;
  const xOf = (i) => padL + (points.length === 1 ? plotW / 2 : (i / (points.length - 1)) * plotW);
  const yOf = (v) => padT + plotH - ((Number(v) || 0) / niceMax) * plotH;

  const ns = "http://www.w3.org/2000/svg";
  const el = (tag, attrs = {}) => {
    const node = document.createElementNS(ns, tag);
    for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, String(v));
    return node;
  };

  const svg = el("svg", { viewBox: "0 0 " + W + " " + H, class: "chart-svg", role: "img", "aria-label": "FLOP Spend Line Chart" });

  const defs = el("defs");
  const grad = el("linearGradient", { id: "flopLineGrad", x1: "0", y1: "0", x2: "0", y2: "1" });
  grad.appendChild(el("stop", { offset: "0%", "stop-color": "#22c55e", "stop-opacity": "0.35" }));
  grad.appendChild(el("stop", { offset: "100%", "stop-color": "#22c55e", "stop-opacity": "0.02" }));
  defs.appendChild(grad);
  svg.appendChild(defs);

  for (let g = 0; g <= 4; g++) {
    const val = (niceMax * (4 - g)) / 4;
    const y = padT + (plotH * g) / 4;
    svg.appendChild(el("line", { x1: padL, y1: y, x2: W - padR, y2: y, stroke: "#1f2937", "stroke-dasharray": "3 4" }));
    const lbl = el("text", { x: padL - 8, y: y + 4, "text-anchor": "end", fill: "#8b9bb4", "font-size": "10.5", "font-family": "ui-monospace, monospace" });
    lbl.textContent = val.toFixed(val >= 10 ? 1 : 2);
    svg.appendChild(lbl);
  }

  const coords = points.map((p, i) => [xOf(i), yOf(p.flop)]);
  const lineD = coords.map(([x, y], i) => (i === 0 ? "M" : "L") + x.toFixed(1) + "," + y.toFixed(1)).join(" ");
  const areaD = lineD + " L" + coords[coords.length - 1][0].toFixed(1) + "," + (padT + plotH).toFixed(1) + " L" + coords[0][0].toFixed(1) + "," + (padT + plotH).toFixed(1) + " Z";

  svg.appendChild(el("path", { d: areaD, fill: "url(#flopLineGrad)" }));
  svg.appendChild(el("path", { d: lineD, fill: "none", stroke: "#4ade80", "stroke-width": "2.4", "stroke-linejoin": "round", "stroke-linecap": "round" }));

  const step = Math.max(1, Math.ceil(points.length / 7));
  points.forEach((p, i) => {
    const [x, y] = coords[i];
    if (i % step === 0 || i === points.length - 1) {
      const xl = el("text", { x, y: H - 6, "text-anchor": "middle", fill: "#8b9bb4", "font-size": "10.5", "font-family": "ui-monospace, monospace" });
      xl.textContent = String(p.label || "");
      svg.appendChild(xl);
    }
    const dot = el("circle", { cx: x, cy: y, r: p.flop > 0 ? 4 : 2.5, fill: p.flop > 0 ? "#4ade80" : "#334155", stroke: "#07090d", "stroke-width": "1.5", class: "chart-dot" });
    const tipText = String(p.label || "") + " — " + Number(p.flop || 0).toFixed(4) + " FLOP (" + (p.sessions || 0) + " settled)";
    const title = el("title");
    title.textContent = tipText;
    dot.appendChild(title);
    dot.addEventListener("mouseenter", () => { if (hoverEl) hoverEl.textContent = tipText; });
    svg.appendChild(dot);
  });

  container.appendChild(svg);
}

function renderPerf() {
  const labels = { "24h": "Last 24 Hours · Settled FLOP Spend", "7d": "Last 7 Days · Settled FLOP Spend", "30d": "Last 30 Days · Settled FLOP Spend" };
  $("pf-range-label").textContent = labels[perfRange] || "";
  if (!perfAnalytics || !perfAnalytics[perfRange]) {
    $("pf-spent").textContent = "0.0000 FLOP";
    $("pf-settled").textContent = "0";
    $("pf-refunded").textContent = "0";
    renderSvgLineChart($("pf-chart"), [], $("pf-hover"));
    return;
  }
  const d = perfAnalytics[perfRange];
  $("pf-spent").textContent = d.spent + " FLOP";
  $("pf-settled").textContent = String(d.settledCount);
  $("pf-refunded").textContent = String(d.refundedCount);
  $("pf-hover").textContent = "Hover over points to inspect";
  renderSvgLineChart($("pf-chart"), d.points, $("pf-hover"));
}

function renderState(s) {
  walletLoaded = !!s.walletLoaded;
  runningTask = s.runningTask;

  $("wallet-locked").classList.toggle("hidden", walletLoaded);
  $("wallet-unlocked").classList.toggle("hidden", !walletLoaded);
  $("btn-refresh").classList.toggle("hidden", !walletLoaded);
  $("btn-logout").classList.toggle("hidden", !walletLoaded);

  if (walletLoaded) {
    $("w-addr").textContent = s.address || "";
    $("w-did-wrap").classList.toggle("hidden", !s.did);
    if (s.did) $("w-did").textContent = s.did;
  }

  const busy = !!runningTask;
  const pill = $("status-pill");
  pill.className = "pill " + (busy ? "busy" : walletLoaded ? "ok" : "");
  $("status-text").textContent = busy ? ("Running: " + runningTask) : walletLoaded ? "Ready" : "No Wallet";
  $("btn-stop").classList.toggle("hidden", !busy);

  $("btn-claim").disabled = !walletLoaded || busy;
  $("btn-spend").disabled = !walletLoaded || busy;
  $("btn-recover").disabled = !walletLoaded || busy;
  $("btn-miners").disabled = busy;
  $("btn-logout").disabled = busy;

  if (s.status) {
    $("st-balance").textContent = s.status.balance + " FLOP";
    $("st-fee").textContent = s.status.feeSession ? ("~" + s.status.feeSession) : "—";
    $("st-fee-sub").textContent = s.status.feeTx ? ("~" + s.status.feeTx + " FLOP / tx") : "Estimated per session";
    $("st-settled").textContent = String(s.status.settled);
    $("st-spent").textContent = "Total spent: " + s.status.spent + " FLOP";
    $("st-pending").textContent = String(s.status.open);
    perfAnalytics = s.status.analytics || null;
    renderPerf();

    const tbody = $("pending-body");
    if (!s.status.pendingList || s.status.pendingList.length === 0) {
      tbody.innerHTML = '<tr><td colspan="4" style="color:var(--muted);text-align:center">No pending channels.</td></tr>';
    } else {
      tbody.innerHTML = s.status.pendingList.map((c) =>
        '<tr><td class="mono">' + escHtml(c.channelId.slice(0, 12)) + '…</td><td>' + escHtml(c.host) + '</td><td>' + escHtml(c.status) + '</td><td class="mono">' + escHtml(c.escrow) + '</td></tr>'
      ).join("");
    }
  } else if (!walletLoaded) {
    $("st-balance").textContent = "—";
    $("st-fee").textContent = "—";
    $("st-settled").textContent = "0";
    $("st-spent").textContent = "Total spent: 0.0000 FLOP";
    $("st-pending").textContent = "0";
    perfAnalytics = null;
    renderPerf();
  }
}

function renderMiners(m) {
  if (!m) return;
  const hint = $("miners-hint");
  if (m.ok.length === 0 && m.cheapestHint) {
    hint.textContent = "No offers under your cap. Cheapest active offer (" + m.cheapestHint.host + ") needs Max Per Session Cap >= " + m.cheapestHint.need + " FLOP.";
    hint.classList.remove("hidden");
  } else {
    hint.classList.add("hidden");
  }
  const tbody = $("miners-body");
  if (m.ok.length === 0) {
    tbody.innerHTML = '<tr><td colspan="6" style="color:var(--muted);text-align:center">No eligible offers found under current cap.</td></tr>';
    return;
  }
  tbody.innerHTML = m.ok.slice(0, 10).map((c) =>
    '<tr><td class="mono">' + escHtml(c.host) + '</td><td>' + escHtml(c.model) + '</td><td class="mono">' + (c.latencyMs ? escHtml(c.latencyMs + "ms") : "—") + '</td><td class="mono">' + escHtml(c.via || "offer") + '</td><td class="mono">' + escHtml(c.escrow) + '</td><td class="mono">' + escHtml(c.score) + '</td></tr>'
  ).join("");
}

function handleFile(file) {
  if (!file) return;
  file.text().then((txt) => {
    selectedKeystore = JSON.parse(txt);
    $("file-label").innerHTML = "Selected: <strong>" + escHtml(file.name) + "</strong>";
    $("wallet-msg").classList.add("hidden");
  }).catch(() => showWalletError("Could not parse JSON file."));
}
$("file-input").onchange = (e) => handleFile(e.target.files[0]);
$("dropzone").ondragover = (e) => { e.preventDefault(); };
$("dropzone").ondrop = (e) => { e.preventDefault(); handleFile(e.dataTransfer.files[0]); };

$("btn-load-wallet").onclick = async () => {
  $("wallet-msg").classList.add("hidden");
  if (!selectedKeystore) return showWalletError("Please select your flop-wallet-*.json file first.");
  const password = $("load-pass").value;
  if (!password) return showWalletError("Please enter your wallet passphrase.");
  try {
    await api("/api/wallet/load", { keystore: selectedKeystore, password });
    $("load-pass").value = "";
    $("w-new-backup").classList.add("hidden");
  } catch (err) { showWalletError(err.message); }
};

$("btn-create-wallet").onclick = async () => {
  $("wallet-msg").classList.add("hidden");
  const p1 = $("new-pass1").value, p2 = $("new-pass2").value;
  if (p1.length < 12) return showWalletError("Passphrase must be at least 12 characters.");
  if (p1 !== p2) return showWalletError("Passphrases do not match.");
  try {
    const res = await api("/api/wallet/create", { password: p1 });
    $("new-pass1").value = ""; $("new-pass2").value = "";
    const blob = new Blob([JSON.stringify(res.keystore, null, 2)], { type: "application/json" });
    const a = document.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = res.filename;
    a.click();
    setTimeout(() => URL.revokeObjectURL(a.href), 4000);
    const bk = $("w-new-backup");
    bk.textContent = "Wallet created and downloaded as " + res.filename + ". Save this file and your passphrase safely!";
    bk.classList.remove("hidden");
  } catch (err) { showWalletError(err.message); }
};

$("btn-logout").onclick = () => api("/api/wallet/logout").catch((e) => appendLog({ ts: "NOW", level: "error", message: e.message }));
$("btn-refresh").onclick = () => api("/api/status").catch((e) => appendLog({ ts: "NOW", level: "error", message: e.message }));
$("btn-stop").onclick = () => api("/api/stop").catch(() => {});

$("btn-claim").onclick = () => api("/api/claim", { retryMinutes: Number($("claim-retry").value) || 0 })
  .catch((e) => appendLog({ ts: "NOW", level: "error", message: e.message }));

$("btn-spend").onclick = () => api("/api/spend", {
  budget: $("sp-budget").value,
  perSession: $("sp-per").value,
  maxPerSession: $("sp-max").value,
  sessions: Number($("sp-sessions").value) || 1,
  maxTokens: Number($("sp-tokens").value) || 64,
  skipHomeNodes: $("sp-skiphome").checked,
  autoClaim: $("sp-autoclaim").checked,
  ignoreFees: $("sp-ignorefees").checked,
  allowForceFallback: false,
}).catch((e) => appendLog({ ts: "NOW", level: "error", message: e.message }));

$("btn-miners").onclick = () => api("/api/miners", {
  perSession: $("sp-per").value,
  maxPerSession: $("sp-max").value,
  maxTokens: Number($("sp-tokens").value) || 64,
  skipHomeNodes: $("sp-skiphome").checked,
}).catch((e) => appendLog({ ts: "NOW", level: "error", message: e.message }));

$("btn-recover").onclick = () => api("/api/recover", { wait: true })
  .catch((e) => appendLog({ ts: "NOW", level: "error", message: e.message }));

const es = new EventSource("/api/events?token=" + encodeURIComponent(TOKEN));
es.addEventListener("init", (e) => {
  const data = JSON.parse(e.data);
  renderState(data);
  if (data.miners) renderMiners(data.miners);
  $("console").innerHTML = "";
  (data.logs || []).forEach(appendLog);
});
es.addEventListener("state", (e) => renderState(JSON.parse(e.data)));
es.addEventListener("miners", (e) => renderMiners(JSON.parse(e.data)));
es.addEventListener("log", (e) => appendLog(JSON.parse(e.data)));
</script>
</body>
</html>`;

// ============================================================================
// 8. BOOTSTRAP
// ============================================================================

function openBrowser(url) {
  try {
    if (process.platform === "darwin") spawn("open", [url], { stdio: "ignore", detached: true }).unref();
    else if (process.platform === "win32") spawn("cmd", ["/c", "start", "", url], { stdio: "ignore", detached: true }).unref();
    else spawn("xdg-open", [url], { stdio: "ignore", detached: true }).unref();
  } catch { /* ignore if headless */ }
}

async function main() {
  if (!process.env.FLOP_RPC_TIMEOUT_MS) process.env.FLOP_RPC_TIMEOUT_MS = "60000";
  await cryptoWaitReady();

  const port = Number(process.env.PORT) || 3847;
  const server = createServer();
  server.listen(port, "127.0.0.1", () => {
    const url = `http://127.0.0.1:${port}`;
    emitLog(`FLOP Pilot v${VERSION} (Cooperative Offer Edition) running at ${url}`, "ok");
    emitLog(`Connected to FLOPMesh offer indexer (${INDEXER_URL}). Keys stay strictly in local memory.`);
    openBrowser(url);
  });
}

main().catch((err) => {
  console.error("Fatal startup error:", err);
  process.exit(1);
});