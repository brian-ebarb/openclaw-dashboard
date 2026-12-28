#!/usr/bin/env node
require('dotenv').config({ path: require('path').join(__dirname, '.env') });
/**
 * Mission Control Relay Server
 * ============================
 * Bridges the browser dashboard ↔ OpenClaw Gateway.
 *
 * Gateway WS:  ws://<host>:<port>       (OpenClaw control plane)
 * Gateway HTTP: http://<host>:<port>     (OpenAI-compat chat API)
 * Relay HTTP:   http://localhost:<relay>  (browser REST)
 * Relay WS:     ws://localhost:<relay>/ws (browser push)
 *
 * The relay connects to the Gateway as an operator client using the
 * documented WebSocket protocol (connect challenge → connect → hello-ok).
 * It then polls RPC methods for health/sessions/presence and forwards
 * real-time events to browser clients.
 *
 * Environment:
 *   OC_HOST / OC_PORT          Gateway host and port (default localhost:18789)
 *   OC_TOKEN                   Gateway token
 *   RELAY_PORT                 Relay HTTP port (default 3001)
 *   RELAY_BIND                 Interface to bind (default 127.0.0.1 — localhost only)
 *   RELAY_AUTH_TOKEN           Shared secret. When set, /api/*, /mc/*, /openclaw/* and
 *                              the /ws upgrade require it (Bearer header, X-Relay-Token,
 *                              relay_token cookie, or ?token=<token> on /ws). When unset,
 *                              the relay is UNAUTHENTICATED (dev mode, localhost only).
 *   SCHEDULER_ENABLED          Set to '1' to enable the post and prompt schedulers.
 *                              Default (unset) = schedulers OFF. Enable only on the live
 *                              host; leave off for any test/dev relay so it can never
 *                              publish scheduled posts or send scheduled prompts.
 */

/* ============================================================
   SECTION MAP — grep-friendly index of this file (top → bottom)
   ------------------------------------------------------------
   CONFIGURATION ......... CFG (env-derived host/port/token/ports)
   DEVICE IDENTITY ....... Ed25519 keypair persistence + signed
                           device payloads for gateway pairing
   STATE ................. what the relay knows about the gateway
   GATEWAY RPC ........... WS client: connect/challenge, gwRpc(),
                           event subscriptions, health/sessions/
                           presence polling, reconnect
   EVENT STREAM .......... handleGwEvent + event ring buffer
   BROWSER WEBSOCKET ..... browserClients + broadcastToBrowsers
   HTTP ROUTES ...........
     /api/status         gateway status snapshot
     /api/sessions       session list, /api/sessions/active
     /api/presence       presence snapshot; /api/events ring buffer
     /api/tasks/*        create/complete task helpers
     /api/agents         agent roster (OpenClaw)
     /api/chat           chat send; /api/chat/history/:agentId;
                         /api/session-history/*sessionKey
     /api/rpc            generic gateway RPC passthrough
     /api/intel          intel feed CRUD (+ file-backed store)
     /api/social-feed    agent social suggestion feed CRUD
     /api/confirmed-posts posts confirmed for scheduled delivery
     /api/scheduled-prompts prompt scheduler CRUD
     /api/wp-categories  WordPress category list
     /api/recent-sales   manual sale log CRUD
     /mc/status          gateway status (legacy MC route)
     /mc/data            dashboard state store; /mc/activity
     /api/expenses/*     overhead + selling cost CRUD
     /api/material-costs product/material CRUD + import/export
     /api/diag           full diagnostic dump
     /api/approval-queues approval queue file browse/edit
     /api/world/*        news, sources, streams, brief (world feeds)
     /openclaw/*         status + agents (legacy)
     /sello-asset/*      n8n asset passthrough proxy
   APPROVAL QUEUES ....... discoverAgentQueues + queue file routes
   SELLO IFRAME PROXY .... strips X-Frame-Options for /sello
   WORLD FEEDS ........... news/source/streams data layer + cache
   SERVER STARTUP ........ http server, ws upgrade, schedulers
   ============================================================ */

const express = require('express');
const http = require('http');
const cors = require('cors');
const { requireRelayToken, verifyWsUpgrade, getToken: getRelayToken, extractToken, tokenEquals } = require('./auth');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { exec } = require('child_process');
let WebSocket, WebSocketServer;
try {
  ({ WebSocket, WebSocketServer } = require('ws'));
} catch {
  console.error('Missing "ws" package. Run: npm install ws');
  process.exit(1);
}

/* ────────────────────────────────────────────────────────────
   CONFIGURATION
   ──────────────────────────────────────────────────────────── */
const CFG = {
  GW_HOST:  process.env.OC_HOST  || 'localhost',
  GW_PORT:  parseInt(process.env.OC_PORT  || '18789', 10),
  GW_TOKEN: process.env.OC_TOKEN,
  RELAY_PORT: parseInt(process.env.RELAY_PORT || '3001', 10),
  RELAY_BIND: process.env.RELAY_BIND || '127.0.0.1',
  POLL_MS:    30000,   // how often to poll health/sessions/presence (fallback — event subscriptions are primary)
  MAX_EVENTS: 1000,    // ring-buffer size for gateway events
  RECONNECT_MS: 5000,  // gateway WS reconnect delay
};
if (!process.env.OC_TOKEN) {
  console.error('[config] OC_TOKEN is required. Add OC_TOKEN=<gateway token> to relay/.env');
  process.exit(1);
}
const GW_WS_URL  = `ws://${CFG.GW_HOST}:${CFG.GW_PORT}`;
const GW_HTTP_URL = `http://${CFG.GW_HOST}:${CFG.GW_PORT}`;

/* ── Writable state directory ──
   All mutable JSON stores and the device keypair default to here so the
   relay can run from a read-only image with a mounted volume. Override with
   RELAY_STATE_DIR; individual *_PATH env vars still win over this default. */
const STATE_DIR = process.env.RELAY_STATE_DIR || __dirname;

console.log(`\n🦞 Mission Control Relay`);
console.log(`   Gateway:  ${GW_WS_URL} (token: ${CFG.GW_TOKEN.slice(0,4)}…)`);
console.log(`   State dir: ${STATE_DIR}`);
console.log(`   Relay:    http://localhost:${CFG.RELAY_PORT}\n`);
if (!getRelayToken()) {
  console.warn('⚠️  RELAY_AUTH_TOKEN not set — relay is UNAUTHENTICATED, fine for localhost only');
}

/* ────────────────────────────────────────────────────────────
   STATE — everything the relay knows about the gateway
   ──────────────────────────────────────────────────────────── */
const STATE = {
  // Gateway connection
  connected: false,        // WS connected + authenticated
  connectError: null,      // last connection error string
  lastConnectAttempt: null,

  // Cached RPC results (real data from gateway)
  health: null,            // from health RPC
  sessions: [],            // from sessions.list RPC
  presence: [],            // from system-presence RPC
  agents: [],              // from config or agents listing

  // Event stream (ring buffer)
  events: [],

  // Chat histories (per agent, for relay-side context)
  chatHistories: {},
  // Pairing flow state
  _pairingInstructionsPrinted: false,
  _awaitingPairing: false,
};

/* ── Pending chat streams: route gateway chat events → HTTP SSE responses ── */
// Key: sessionKey, Value: { res, runId, fullText, timeout }
const pendingChatStreams = new Map();

/* ────────────────────────────────────────────────────────────
   GATEWAY WEBSOCKET CLIENT
   Implements the OpenClaw Gateway WS protocol with Ed25519
   device identity. Public key & signature sent as base64.
   ──────────────────────────────────────────────────────────── */
let gwWs = null;
let gwReconnectTimer = null;
let gwPollTimer = null;
let rpcCounter = 0;
const pendingRpc = new Map();  // id → { resolve, reject, timer }

/* ── Ed25519 device identity (persistent) ── */
const DEVICE_KEY_PATH = process.env.DEVICE_KEY_PATH || path.join(STATE_DIR, '.device-keypair.json');
let deviceKeys = null;

/** Load the persisted Ed25519 device keypair from disk, or generate and save a new one. */
function loadOrCreateDeviceKeys() {
  if (deviceKeys) return deviceKeys;
  try {
    if (fs.existsSync(DEVICE_KEY_PATH)) {
      const saved = JSON.parse(fs.readFileSync(DEVICE_KEY_PATH, 'utf-8'));
      deviceKeys = {
        publicKey: crypto.createPublicKey({ key: Buffer.from(saved.spkiDer, 'base64'), format: 'der', type: 'spki' }),
        privateKey: crypto.createPrivateKey({ key: Buffer.from(saved.pkcs8Der, 'base64'), format: 'der', type: 'pkcs8' }),
        rawPubBytes: Buffer.from(saved.rawPub, 'base64'),
        deviceId: saved.deviceId,
      };
      console.log(`[GW] Loaded device identity: ${deviceKeys.deviceId.slice(0,12)}…`);
      return deviceKeys;
    }
  } catch (e) { console.warn(`[GW] Key load failed: ${e.message}, regenerating…`); }

  const kp = crypto.generateKeyPairSync('ed25519');
  // SPKI DER for Ed25519: 12-byte header + 32-byte raw key
  const spkiDer = kp.publicKey.export({ format: 'der', type: 'spki' });
  const rawPub = spkiDer.subarray(spkiDer.length - 32);
  const deviceId = crypto.createHash('sha256').update(rawPub).digest('hex');

  deviceKeys = { publicKey: kp.publicKey, privateKey: kp.privateKey, rawPubBytes: rawPub, deviceId };

  try {
    fs.writeFileSync(DEVICE_KEY_PATH, JSON.stringify({
      spkiDer: spkiDer.toString('base64'),
      pkcs8Der: kp.privateKey.export({ format: 'der', type: 'pkcs8' }).toString('base64'),
      rawPub: rawPub.toString('base64'),
      deviceId,
    }));
    console.log(`[GW] New device identity: ${deviceId.slice(0,12)}…`);
  } catch (e) { console.warn(`[GW] Key save failed: ${e.message}`); }
  return deviceKeys;
}

// Standard base64 → base64url (RFC 4648 §5): replace +→-, /→_, strip =
function toBase64Url(buf) {
  return buf.toString('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

const RELAY_SCOPES = ['operator.read', 'operator.write', 'operator.admin'];

function buildDevicePayload(nonce) {
  const dk = loadOrCreateDeviceKeys();
  const now = Date.now();
  const scopeStr = RELAY_SCOPES.join(',');

  // v2 payload appends nonce (server tries v3 then v2, never v1)
  const payload = `v2|${dk.deviceId}|cli|backend|operator|${scopeStr}|${now}|${CFG.GW_TOKEN}|${nonce || ''}`;
  const sig = crypto.sign(null, Buffer.from(payload, 'utf-8'), dk.privateKey);

  console.log(`[GW] Signed v2 payload (${payload.length} chars), nonce=${(nonce||'').slice(0,8)}…`);

  return {
    id: dk.deviceId,
    publicKey: toBase64Url(dk.rawPubBytes),   // base64url, no padding
    signature: toBase64Url(sig),               // base64url, no padding
    signedAt: now,
    nonce: nonce || undefined,
  };
}

function gwConnect() {
  if (gwWs && (gwWs.readyState === WebSocket.OPEN || gwWs.readyState === WebSocket.CONNECTING)) return;
  STATE.lastConnectAttempt = new Date().toISOString();
  STATE.connectError = null;
  console.log(`[GW] Connecting to ${GW_WS_URL}…`);
  loadOrCreateDeviceKeys();

  try { gwWs = new WebSocket(GW_WS_URL); }
  catch (err) { STATE.connectError = err.message; gwScheduleReconnect(); return; }

  gwWs.on('open', () => console.log('[GW] WebSocket open, waiting for connect.challenge…'));

  gwWs.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    // Phase 1: connect.challenge → send connect
    if (msg.type === 'event' && msg.event === 'connect.challenge') {
      const nonce = msg.payload?.nonce;
      console.log(`[GW] Got challenge (nonce: ${(nonce||'').slice(0,8)}…), authenticating…`);
      const device = buildDevicePayload(nonce);
      gwWs.send(JSON.stringify({
        type: 'req',
        id: `connect-${Date.now()}`,
        method: 'connect',
        params: {
          minProtocol: 4, maxProtocol: 4,
          client: { id: 'cli', version: '2.0.0', platform: 'linux', mode: 'backend' },
          role: 'operator',
          scopes: RELAY_SCOPES,
          caps: ['chat-only-assistant-text', 'tool-events'], commands: [], permissions: {},
          auth: { token: CFG.GW_TOKEN },
          locale: 'en-US',
          userAgent: 'mc-relay/2.0.0',
          device,
        },
      }));
      return;
    }

    // Phase 2: hello-ok or error
    if (msg.type === 'res' && msg.id?.startsWith('connect-')) {
      if (msg.error) {
        const errMsg = msg.error.message || msg.error.detail || '';
        const errCause = msg.error.cause || msg.error.code || '';
        const isPairing = /pairing.required|not.paired/i.test(errMsg + errCause + JSON.stringify(msg.error));
        const isDeviceMismatch = /device.identity.mismatch|device-id-mismatch/i.test(errMsg + errCause);

        if (isPairing && !STATE._pairingInstructionsPrinted) {
          const dk = loadOrCreateDeviceKeys();
          console.log('');
          console.log('╔══════════════════════════════════════════════════════════╗');
          console.log('║  DEVICE PAIRING REQUIRED                                ║');
          console.log('╠══════════════════════════════════════════════════════════╣');
          console.log('║                                                          ║');
          console.log(`║  Device ID: ${dk.deviceId.slice(0,20)}…`);
          console.log('║                                                          ║');
          console.log('║  Run this in your OpenClaw container:                    ║');
          console.log('║                                                          ║');
          console.log('║  1. List pending requests:                               ║');
          console.log(`║     docker exec <container> openclaw devices list`);
          console.log('║                                                          ║');
          console.log('║  2. Find the request with:                               ║');
          console.log(`║     deviceId: "${dk.deviceId.slice(0,16)}…"`);
          console.log('║     clientId: "cli", mode: "backend"                     ║');
          console.log('║                                                          ║');
          console.log('║  3. Approve it:                                          ║');
          console.log('║     docker exec <container> openclaw devices approve <id>║');
          console.log('║                                                          ║');
          console.log('║  Relay will auto-connect once approved (checking every   ║');
          console.log('║  15 seconds).                                            ║');
          console.log('╚══════════════════════════════════════════════════════════╝');
          console.log('');
          STATE._pairingInstructionsPrinted = true;
          STATE._awaitingPairing = true;
        } else if (isPairing) {
          // Already printed instructions, just quietly retry
          console.log('[GW] Still awaiting device pairing approval…');
        } else if (isDeviceMismatch) {
          console.error(`[GW] Device identity mismatch — deleting keypair and regenerating…`);
          try { fs.unlinkSync(DEVICE_KEY_PATH); } catch {}
          deviceKeys = null;
          loadOrCreateDeviceKeys();
          STATE._pairingInstructionsPrinted = false;
        } else {
          console.error(`[GW] Auth failed: ${errMsg || JSON.stringify(msg.error)}`);
        }

        STATE.connectError = isPairing ? 'Awaiting device pairing approval' : `Auth failed: ${errMsg}`;
        STATE.connected = false;
        broadcastToBrowsers({ type: 'GW_STATUS', data: getGwStatus() });
        return;
      }
      STATE.connected = true; STATE.connectError = null;
      STATE._pairingInstructionsPrinted = false;
      STATE._awaitingPairing = false;
      console.log('[GW] ✅ Authenticated — hello-ok');
      broadcastToBrowsers({ type: 'GW_STATUS', data: getGwStatus() });
      gwStartPolling();
      gwSubscribe();   // first connect AND every reconnect — subscribe to live event streams
      return;
    }

    // Phase 3: RPC responses
    if (msg.type === 'res' && pendingRpc.has(msg.id)) {
      const p = pendingRpc.get(msg.id);
      pendingRpc.delete(msg.id);
      clearTimeout(p.timer);
      if (msg.ok) {
        console.log(`[RPC] ← ${msg.id}: ok (payload keys: ${Object.keys(msg.payload||{}).join(',')||'none'})`);
        p.resolve(msg.payload);
      } else {
        console.log(`[RPC] ← ${msg.id}: error`, JSON.stringify(msg.error||msg).slice(0,200));
        p.reject(msg.error);
      }
      return;
    }

    // Phase 4: live events
    if (msg.type === 'event') {
      handleGwEvent(msg);
      return;
    }

    // Catch-all: log any unhandled message types
    if (msg.type === 'res') {
      console.warn(`[GW] Unhandled res id=${msg.id} ok=${msg.ok} (not in pendingRpc)`);
    } else {
      console.warn(`[GW] Unhandled msg type=${msg.type}`, JSON.stringify(msg).slice(0,150));
    }
  });

  gwWs.on('error', (err) => {
    STATE.connectError = err.message;
    console.error(`[GW] WS error: ${err.message}`);
  });

  gwWs.on('close', (code, reason) => {
    const wasConnected = STATE.connected;
    STATE.connected = false;
    if (gwPollTimer) { clearInterval(gwPollTimer); gwPollTimer = null; }
    const reasonStr = reason?.toString() || '';
    if (wasConnected) console.log(`[GW] WebSocket closed (${code}). ${reasonStr}`);
    else console.log(`[GW] WebSocket closed (${code}). Never authenticated.`);
    broadcastToBrowsers({ type: 'GW_STATUS', data: getGwStatus() });
    gwScheduleReconnect();
  });
}

function gwScheduleReconnect() {
  if (gwReconnectTimer) return;
  const delay = STATE._awaitingPairing ? 15000 : 5000;
  gwReconnectTimer = setTimeout(() => { gwReconnectTimer = null; gwConnect(); }, delay);
}

/** Send a gateway RPC request and resolve with the result; rejects on WS-down or 10s timeout.
 * @param {string} method — gateway RPC method name
 * @param {object} [params] — method parameters
 * @returns {Promise<object>} result payload */
function gwRpc(method, params = {}) {
  return new Promise((resolve, reject) => {
    if (!gwWs || gwWs.readyState !== WebSocket.OPEN) return reject(new Error('GW not connected'));
    const id = `rpc-${++rpcCounter}`;
    const timer = setTimeout(() => { pendingRpc.delete(id); reject(new Error('RPC timeout')); }, 10000);
    pendingRpc.set(id, { resolve, reject, timer });
    console.log(`[RPC] → ${id}: ${method}`);
    gwWs.send(JSON.stringify({ type: 'req', id, method, params }));
  });
}

/* ── Subscribe to gateway event streams (called on first connect + every reconnect) ── */
function gwActiveSession() {
  // Derive the active session the same way the rest of the file does:
  // default agent → agent:<agentId>:main (falls back to first agent, then 'main')
  const defaultAgent = STATE.agents.find(a => a.default);
  const agentId = (defaultAgent && defaultAgent.id)
    || (STATE.agents[0] && STATE.agents[0].id)
    || 'main';
  return { agentId, sessionKey: `agent:${agentId}:main` };
}

function gwSubscribe() {
  const { agentId, sessionKey: sk } = gwActiveSession();
  STATE.activeSessionKey = sk;
  console.log(`[GW] Subscribing to event streams (active session: ${sk})…`);
  gwRpc('sessions.subscribe', { limit: 60 })
    .then(() => console.log('[GW] ✓ sessions.subscribe ok'))
    .catch(e => console.error(`[GW] sessions.subscribe failed: ${e.message}`));
  gwRpc('sessions.messages.subscribe', { key: sk })
    .then(() => console.log('[GW] ✓ sessions.messages.subscribe ok'))
    .catch(e => console.error(`[GW] sessions.messages.subscribe failed: ${e.message}`));
  // Reconnect recovery: pull recent chat history for the active session
  gwRpc('chat.history', { sessionKey: sk })
    .then(result => {
      const messages = (result && (result.messages || result.history || result.log)) || [];
      if (Array.isArray(messages) && messages.length > 0) {
        STATE.chatHistories[agentId] = messages.map(m => ({
          role: m.role || (m.isAssistant ? 'assistant' : 'user'),
          content: typeof m.content === 'string' ? m.content : (m.text || ''),
        })).slice(-40);
        console.log(`[GW] chat.history: recovered ${messages.length} messages for ${sk}`);
      }
    })
    .catch(e => console.error(`[GW] chat.history recovery failed for ${sk}: ${e.message}`));
}

/* ── Poll gateway for real data ── */
function gwStartPolling() {
  if (gwPollTimer) clearInterval(gwPollTimer);
  gwPollNow();
  gwPollTimer = setInterval(gwPollNow, CFG.POLL_MS);
}

async function gwPollNow() {
  try {
    console.log('[RPC] Polling health, sessions.list, system-presence, agents.list…');
    const [health, sessions, presence, agentsList] = await Promise.allSettled([
      gwRpc('health'), gwRpc('sessions.list', { limit: 60, excludeSubagents: true, excludeCron: true }), gwRpc('system-presence'), gwRpc('agents.list'),
    ]);
    console.log(`[RPC] health=${health.status}${health.status==='rejected'?' err='+health.reason:''}  sessions=${sessions.status}${sessions.status==='rejected'?' err='+sessions.reason:''}  presence=${presence.status}${presence.status==='rejected'?' err='+presence.reason:''}  agents=${agentsList.status}${agentsList.status==='rejected'?' err='+agentsList.reason:''}`);
    if (health.status === 'fulfilled') STATE.health = health.value;
    if (sessions.status === 'fulfilled') {
      // sessions.list returns { ts, path, count, defaults, sessions: [...] }
      const raw = sessions.value;
      if (Array.isArray(raw)) {
        STATE.sessions = raw;
      } else if (raw && Array.isArray(raw.sessions)) {
        STATE.sessions = raw.sessions;
      } else {
        console.log(`[RPC] sessions.list unexpected shape:`, JSON.stringify(raw).slice(0, 300));
        STATE.sessions = [];
      }
      // Filter out heartbeat-classified rows — keep main + direct sessions only.
      // (Do NOT use excludeSystem in the RPC params: it also drops the agents' :main rows.)
      if (Array.isArray(STATE.sessions)) {
        STATE.sessions = STATE.sessions.filter(r => r && r.classification !== 'heartbeat');
      }
      console.log(`[RPC] Sessions parsed: ${STATE.sessions.length} sessions`);
    }
    if (presence.status === 'fulfilled') {
      // system-presence may return an array or { presence: [...] }
      const raw = presence.value;
      if (Array.isArray(raw)) {
        STATE.presence = raw;
      } else if (raw && Array.isArray(raw.presence)) {
        STATE.presence = raw.presence;
      } else {
        STATE.presence = [];
      }
    }
    if (agentsList.status === 'fulfilled') {
      // agents.list may return an array or { agents: [...] }
      const raw = agentsList.value;
      const list = Array.isArray(raw) ? raw : (raw && Array.isArray(raw.agents) ? raw.agents : null);
      if (list) {
        STATE.agents = list.map(a => ({
          id:      a.id      || a.clawId || a.name,
          clawId:  a.clawId  || a.id,
          name:    a.identity?.name  || a.name  || a.id,
          role:    a.identity?.theme || a.role  || '',
          model:   a.model   || '',
          type:    a.type    || 'brain',
          default: a.default || false,
        }));
        console.log(`[RPC] agents.list parsed: ${STATE.agents.length} agents`);
      }
    } else {
      // Fallback: derive agents from system-presence (agent-type clients)
      if (presence.status === 'fulfilled' && STATE.presence.length > 0) {
        const agentsFromPresence = STATE.presence.filter(p => p.type === 'agent' || p.clientType === 'agent');
        if (agentsFromPresence.length > 0) {
          STATE.agents = agentsFromPresence.map(p => ({
            id:      p.id      || p.clientId || p.name,
            clawId:  p.clawId  || p.id || p.clientId,
            name:    p.identity?.name  || p.name  || p.id,
            role:    p.identity?.theme || p.role  || '',
            model:   p.model   || '',
            type:    p.type    || 'brain',
            default: p.default || false,
          }));
          console.log(`[RPC] agents derived from presence: ${STATE.agents.length}`);
        }
      }
      // else keep STATE.agents from last successful poll
    }
    broadcastToBrowsers({ type: 'GW_STATE', data: getFullState() });
  } catch (e) { console.error('[RPC] Poll error:', e.message); }
}

/* ── Handle real-time gateway events ── */
function handleGwEvent(msg) {
  const evt = { event: msg.event, payload: msg.payload, ts: Date.now(), seq: msg.seq };
  STATE.events.push(evt);
  if (STATE.events.length > 1000) STATE.events = STATE.events.slice(-800);

  // ── Route chat events to pending HTTP SSE streams ──
  // Log ALL events when we have pending chat streams (for debugging)
  if (pendingChatStreams.size > 0) {
    console.log(`[Chat-Debug] Event "${msg.event}" arrived, ${pendingChatStreams.size} pending stream(s): [${Array.from(pendingChatStreams.keys()).join(', ')}]`);
  }

  if (msg.event === 'chat' && msg.payload) {
    const p = msg.payload;
    const sk = p.sessionKey || p.session_key || p.session || '';
    // Log full structure on first few events for debugging
    if (STATE._chatEvtLogCount == null) STATE._chatEvtLogCount = 0;
    if (STATE._chatEvtLogCount < 30) {
      STATE._chatEvtLogCount++;
      console.log(`[Chat-Event] #${STATE._chatEvtLogCount} sk="${sk}" KEYS: [${Object.keys(p).join(',')}]`);
      console.log(`[Chat-Event] #${STATE._chatEvtLogCount} FULL:`, JSON.stringify(p).slice(0, 800));
    } else {
      console.log(`[Chat-Event] state=${p.state||p.type||'?'} sk="${sk}" pending=${pendingChatStreams.size} match=${!!pendingChatStreams.get(sk)}`);
    }

    const pending = sk && pendingChatStreams.get(sk);
    if (pending) {
      try {
        // Detect delta: various possible field names
        const stateField = p.state || p.type || p.status || '';
        const isDelta = stateField === 'delta' || stateField === 'streaming';
        const isFinal = stateField === 'final' || stateField === 'done' || stateField === 'complete' || stateField === 'finished';
        const isError = stateField === 'error' || stateField === 'failed' || stateField === 'aborted';

        // Extract text from OpenClaw message format:
        //   p.message.content = [{ type: "text", text: "..." }, ...]
        //   or p.message.content = "plain string"
        //   or p.text / p.delta / p.content / p.chunk
        function extractText(obj) {
          if (!obj) return '';
          // Direct text fields
          if (obj.text && typeof obj.text === 'string') return obj.text;
          if (obj.delta && typeof obj.delta === 'string') return obj.delta;
          if (obj.deltaText && typeof obj.deltaText === 'string') return obj.deltaText;
          if (obj.chunk && typeof obj.chunk === 'string') return obj.chunk;
          // Nested message object (OpenClaw chat event format)
          if (obj.message) {
            const m = obj.message;
            if (typeof m === 'string') return m;
            if (typeof m.text === 'string') return m.text;
            if (typeof m.content === 'string') return m.content;
            if (Array.isArray(m.content)) {
              return m.content
                .filter(b => b.type === 'text' && b.text)
                .map(b => b.text)
                .join('\n');
            }
          }
          // Content array directly on payload
          if (Array.isArray(obj.content)) {
            return obj.content
              .filter(b => b.type === 'text' && b.text)
              .map(b => b.text)
              .join('\n');
          }
          if (typeof obj.content === 'string') return obj.content;
          return '';
        }

        const textContent = extractText(p);

        if (isDelta && textContent) {
          // p.replace === true: this frame carries a full snapshot — reset accumulated text first
          if (p.replace === true) pending.fullText = '';
          // Some implementations send accumulated text, some send just the delta
          let deltaChunk = textContent;
          if (textContent.length > pending.fullText.length && textContent.startsWith(pending.fullText)) {
            // Accumulated text — extract just the new part
            deltaChunk = textContent.slice(pending.fullText.length);
            pending.fullText = textContent;
          } else {
            // Pure delta
            pending.fullText += deltaChunk;
          }
          if (deltaChunk) {
            pending.res.write(`data: ${JSON.stringify({ type: 'delta', text: deltaChunk })}\n\n`);
          }
        } else if (isFinal) {
          const finalText = pending.fullText || extractText(p);
          // Extract full content blocks (tool_use, tool_result, text) from final message
          let finalBlocks = null;
          const rawContent = (p.message && Array.isArray(p.message.content)) ? p.message.content
                           : Array.isArray(p.content) ? p.content
                           : null;
          if (rawContent && rawContent.some(b => b.type !== 'text')) {
            finalBlocks = rawContent;
          }
          pending.res.write(`data: ${JSON.stringify({ type: 'done', text: finalText, blocks: finalBlocks })}\n\n`);
          pending.res.end();
          clearTimeout(pending.timeout);
          pendingChatStreams.delete(sk);
          console.log(`[Chat] ✓ Stream complete for ${sk} (${finalText.length} chars, blocks=${finalBlocks ? finalBlocks.length : 0})`);
          // Save to history — preserve blocks if present
          if (pending.agentId && (finalText || finalBlocks)) {
            if (!STATE.chatHistories[pending.agentId]) STATE.chatHistories[pending.agentId] = [];
            STATE.chatHistories[pending.agentId].push({ role: 'assistant', content: finalBlocks || finalText });
          }
        } else if (isError) {
          pending.res.write(`data: ${JSON.stringify({ type: 'error', error: p.error || p.message || 'Agent error' })}\n\n`);
          pending.res.end();
          clearTimeout(pending.timeout);
          pendingChatStreams.delete(sk);
        } else if (!isDelta && !isFinal && !isError) {
          // Unknown state — log it but don't crash
          console.log(`[Chat-Event] Unknown state="${stateField}" for session ${sk}, ignoring`);
        }
      } catch (e) {
        console.error(`[Chat] Stream write error for ${sk}:`, e.message);
        pendingChatStreams.delete(sk);
      }
    }
  }

  // ── sessions.changed — keep STATE.sessions in sync with the gateway ──
  if (msg.event === 'sessions.changed') {
    try {
      const p = msg.payload || {};
      // Defensive shape inspection: the row may be at payload.session, or on the payload itself.
      const row = (p && typeof p.session === 'object' && p.session) ? p.session : (p && typeof p === 'object' ? p : null);
      const key = row && typeof row.key === 'string' ? row.key : null;
      const removed = p && p.removed === true;
      if (key) {
        if (removed) {
          const idx = STATE.sessions.findIndex(r => r && r.key === key);
          if (idx !== -1) STATE.sessions.splice(idx, 1);
        } else {
          const idx = STATE.sessions.findIndex(r => r && r.key === key);
          if (idx !== -1) STATE.sessions[idx] = row;
          else STATE.sessions.push(row);
        }
        broadcastToBrowsers({ type: 'SESSIONS_CHANGED', data: row });
      }
      // Unexpected payload shape → ignore silently (no crash)
    } catch (e) {
      // Never let a malformed payload kill the event dispatcher
    }
  }

  // Forward to browsers (skip noisy ticks and thinking-only agent frames)
  const isThinkingFrame = msg.event === 'agent' && msg.payload && msg.payload.stream === 'thinking';
  if (msg.event !== 'tick' && !isThinkingFrame) {
    broadcastToBrowsers({ type: 'GW_EVENT', data: evt });
    if (msg.event !== 'connect.challenge') {
      console.log(`[GW] Event: ${msg.event}`);
    }
  }
}

/* ── Gateway HTTP health check (for REST endpoints) ── */
async function gwHttpHealthCheck() {
  // Just check if the gateway HTTP port responds at all (root or /health)
  try {
    const res = await fetch(GW_HTTP_URL, { signal: AbortSignal.timeout(4000) }).catch(() => null);
    return { httpAlive: !!res, status: res?.status };
  } catch { return { httpAlive: false }; }
}

/* ── Status summaries ── */
function getGwStatus() {
  return {
    connected: STATE.connected,
    error: STATE.connectError,
    lastAttempt: STATE.lastConnectAttempt,
    gwUrl: GW_WS_URL,
    method: 'websocket',
  };
}

function getFullState() {
  return {
    connected: STATE.connected,
    error: STATE.connectError,
    health: STATE.health,
    sessions: STATE.sessions,
    presence: STATE.presence,
    eventCount: STATE.events.length,
  };
}

/* ────────────────────────────────────────────────────────────
   BROWSER WEBSOCKET SERVER
   Browsers connect here to receive real-time pushes.
   ──────────────────────────────────────────────────────────── */
const browserClients = new Set();

/** JSON-serialize msg and send it to every connected browser client (counts live sends). */
function broadcastToBrowsers(msg) {
  const json = JSON.stringify(msg);
  let sent = 0;
  for (const ws of browserClients) {
    if (ws.readyState === WebSocket.OPEN) { ws.send(json); sent++; }
  }
  if (msg.type === 'GW_STATE') console.log(`[WS] Broadcast GW_STATE to ${sent}/${browserClients.size} browsers`);
}

/* ────────────────────────────────────────────────────────────
   EXPRESS REST API
   ──────────────────────────────────────────────────────────── */
const app = express();
// CORS: only the permissive default when auth is OFF. With RELAY_AUTH_TOKEN set the
// dashboard is same-origin, so we do NOT hand out cross-origin headers.
if (!getRelayToken()) app.use(cors());
app.use(express.json({ limit: '5mb' }));

// Serve dashboard HTML — static assets stay PUBLIC (login screen needs them)
app.use(express.static(path.join(__dirname, '..', 'dashboard')));

/* ── Shared-secret auth gate for /api/*, /mc/*, /openclaw/* (no-op when token unset) */
app.use(requireRelayToken);

/* ── POST/GET /api/auth — browser stores the token as a cookie after the prompt ── */
app.all('/api/auth', (req, res) => {
  const expected = getRelayToken();
  let provided = (req.query && typeof req.query.token === 'string') ? req.query.token : '';
  if (!provided) provided = extractToken(req);
  if (expected && !tokenEquals(provided, expected)) {
    return res.status(401).json({ ok: false, error: 'Invalid relay token' });
  }
  res.setHeader('Set-Cookie', `relay_token=${encodeURIComponent(provided)}; HttpOnly; SameSite=Lax; Path=/`);
  res.json({ ok: true });
});

/* ── GET /api/status — real gateway status ── */
app.get('/api/status', async (req, res) => {
  const httpCheck = await gwHttpHealthCheck();
  res.json({
    gateway: {
      wsConnected: STATE.connected,
      wsError: STATE.connectError,
      httpAlive: httpCheck.httpAlive,
      url: GW_WS_URL,
    },
    health: STATE.health,
    eventCount: STATE.events.length,
    relay: { upSince: relayStartTime },
  });
});

const fetch = (...args) => import('node-fetch').then(({default: fetch}) => fetch(...args));

/* ── GET /api/sessions — real session list ── */
app.get('/api/sessions', (req, res) => {
  res.json({ sessions: STATE.sessions, stale: !STATE.connected });
});

/* ── POST /api/sessions/active — switch the live-subscribed session ── */
app.post('/api/sessions/active', async (req, res) => {
  const key = req.body && req.body.key;
  if (!key || typeof key !== 'string') {
    return res.status(400).json({ ok: false, error: 'key is required' });
  }
  try {
    if (STATE.activeSessionKey && STATE.activeSessionKey !== key) {
      try {
        await gwRpc('sessions.messages.unsubscribe', { key: STATE.activeSessionKey });
      } catch (e) {
        console.error(`[GW] unsubscribe failed for ${STATE.activeSessionKey}: ${e.message}`);
      }
    }
    // Derive agentId from the key when it follows the agent:<agentId>:... shape
    const params = { key };
    const m = /^agent:([^:]+):/.exec(key);
    if (m) params.agentId = m[1];
    await gwRpc('sessions.messages.subscribe', params);
    STATE.activeSessionKey = key;
    console.log(`[GW] ✓ Active session switched to ${key}`);
    res.json({ ok: true, key });
  } catch (e) {
    res.status(500).json({ ok: false, error: e.message || 'Gateway error' });
  }
});

/* ── GET /api/presence — real connected clients ── */
app.get('/api/presence', (req, res) => {
  res.json({ presence: STATE.presence, stale: !STATE.connected });
});

/* ── GET /api/events — buffered gateway events ── */
app.get('/api/events', (req, res) => {
  const since = req.query.since ? parseInt(req.query.since) : 0;
  const filtered = since > 0
    ? STATE.events.slice(since)
    : STATE.events.slice(-100);
  res.json({ events: filtered, total: STATE.events.length });
});

/* ── POST /api/tasks/create — agents call this to push a task to the dashboard ── */
app.post('/api/tasks/create', (req, res) => {
  const { agentId, title, fromAgentId, fromAgentName } = req.body || {};
  if (!agentId || !title) {
    return res.status(400).json({ error: 'agentId and title are required' });
  }
  broadcastToBrowsers({
    type: 'TASK_CREATED',
    data: { agentId, title, fromAgentId: fromAgentId || null, fromAgentName: fromAgentName || null },
  });
  console.log(`[Tasks] Task created for agent "${agentId}"${fromAgentId ? ` by "${fromAgentId}"` : ''}: ${title.slice(0, 80)}`);
  res.json({ ok: true });
});

/* ── POST /api/tasks/complete — agents call this to mark their task done ── */
app.post('/api/tasks/complete', (req, res) => {
  const { agentId, fromAgentId } = req.body || {};
  if (!agentId) {
    return res.status(400).json({ error: 'agentId is required' });
  }
  broadcastToBrowsers({
    type: 'TASK_COMPLETED',
    data: { agentId, fromAgentId: fromAgentId || null },
  });
  console.log(`[Tasks] Task completed for agent "${agentId}"${fromAgentId ? ` by "${fromAgentId}"` : ''}`);
  res.json({ ok: true });
});

/* ── GET /api/agents — dynamic agents from gateway ── */
app.get('/api/agents', (req, res) => {
  res.json({
    agents: STATE.agents,
    gatewayConnected: STATE.connected,
  });
});

/* ── POST /api/chat — send message via gateway WS RPC (chat.send) ── */
app.post('/api/chat', async (req, res) => {
  const { agentId, message, sessionKey } = req.body;
  console.log(`[Chat] /api/chat — agent: ${agentId}, msg: "${(message||'').slice(0,50)}"`);
  if (!agentId || !message) {
    return res.status(400).json({ error: 'agentId and message required' });
  }
  if (!STATE.connected) {
    return res.status(503).json({ error: 'Gateway not connected' });
  }

  // Derive a proper agent-scoped session key
  // OpenClaw routes messages to agents based on session key format: agent:<agentId>:<label>
  // Honour the request's sessionKey when it is a valid agent key; otherwise default to agent:<agentId>:main
  const sk = (sessionKey && /^agent:[^:]+:.+/.test(sessionKey)) ? sessionKey : `agent:${agentId}:main`;

  // Save user message to local history
  if (!STATE.chatHistories[agentId]) STATE.chatHistories[agentId] = [];
  STATE.chatHistories[agentId].push({ role: 'user', content: message });
  if (STATE.chatHistories[agentId].length > 40) {
    STATE.chatHistories[agentId] = STATE.chatHistories[agentId].slice(-40);
  }

  // Open SSE stream
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    'Connection': 'keep-alive',
  });

  try {
    // Register pending stream BEFORE sending RPC so we don't miss early events
    const chatTimeout = setTimeout(() => {
      if (pendingChatStreams.has(sk)) {
        console.log(`[Chat] ⏰ Timeout for ${sk}`);
        res.write(`data: ${JSON.stringify({ type: 'error', error: 'Chat response timeout (600s)' })}\n\n`);
        res.end();
        pendingChatStreams.delete(sk);
      }
    }, 600000);

    pendingChatStreams.set(sk, { res, agentId, fullText: '', timeout: chatTimeout });

    console.log(`[Chat] → chat.send (session: ${sk})`);
    const idempotencyKey = `mc-${Date.now()}-${Math.random().toString(36).slice(2,8)}`;
    const result = await gwRpc('chat.send', {
      sessionKey: sk,
      message: message,
      idempotencyKey,
    });
    console.log(`[Chat] ← chat.send ack: ${JSON.stringify(result)}`);

    // If RPC returned immediately with status "ok" and no streaming expected
    if (result.status === 'ok' && !pendingChatStreams.has(sk)) {
      // Already handled by event stream
    }
    // Otherwise, the response will come via chat events routed by handleGwEvent

    // Handle client disconnect
    req.on('close', () => {
      if (pendingChatStreams.has(sk)) {
        clearTimeout(pendingChatStreams.get(sk).timeout);
        pendingChatStreams.delete(sk);
        console.log(`[Chat] Client disconnected for ${sk}`);
      }
    });

  } catch (err) {
    console.error(`[Chat] RPC error:`, err.message);
    pendingChatStreams.delete(sk);
    res.write(`data: ${JSON.stringify({ type: 'error', error: err.message })}\n\n`);
    res.end();
  }
});

/* ── POST /api/rpc — raw RPC passthrough (for debugging/advanced) ── */
app.post('/api/rpc', async (req, res) => {
  const { method, params } = req.body;
  if (!method) return res.status(400).json({ error: 'method required' });

  try {
    const result = await gwRpc(method, params || {});
    res.json({ ok: true, result });
  } catch (err) {
    res.json({ ok: false, error: err.message });
  }
});

/* ────────────────────────────────────────────────────────────
   INTEL FEED — File-backed intel store
   Agents can write to this via:
   1. Direct filesystem: edit INTEL_FEED_PATH with their file tools
   2. HTTP POST to /api/intel (from n8n, scripts, etc.)
   Dashboard merges this feed with localStorage on load.
   ──────────────────────────────────────────────────────────── */

// Default: relay working dir. Override with INTEL_FEED_PATH env var.
// For OpenClaw workspace integration, set to e.g. ~/.openclaw/workspace/intel-feed.json
const INTEL_FEED_PATH = process.env.INTEL_FEED_PATH
  || path.join(STATE_DIR, 'intel-feed.json');

/** Read the intel feed file; returns [] if missing/unreadable. Accepts a bare array or {items:[…]}. */
function readIntelFeed() {
  try {
    if (!fs.existsSync(INTEL_FEED_PATH)) return [];
    const raw = fs.readFileSync(INTEL_FEED_PATH, 'utf-8');
    const data = JSON.parse(raw);
    return Array.isArray(data) ? data : (data.items || []);
  } catch (e) {
    console.warn('[Intel] Failed to read feed:', e.message);
    return [];
  }
}

/** Write the intel feed file; returns true on success, false (and logs) on write error. */
function writeIntelFeed(items) {
  try {
    fs.writeFileSync(INTEL_FEED_PATH, JSON.stringify(items, null, 2), 'utf-8');
    return true;
  } catch (e) {
    console.error('[Intel] Failed to write feed:', e.message);
    return false;
  }
}

/* GET /api/intel — read all intel items from the feed file */
app.get('/api/intel', (req, res) => {
  let items = readIntelFeed();
  // Assign stable IDs to any items that lack them, then persist so DELETE works
  let changed = false;
  items = items.map(item => {
    if (!item.id) {
      item.id = `intel-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`;
      changed = true;
    }
    return item;
  });
  if (changed) writeIntelFeed(items);
  res.json({ items, source: INTEL_FEED_PATH, count: items.length });
});

/* POST /api/intel — add one or more intel items */
app.post('/api/intel', (req, res) => {
  const incoming = req.body;
  const items = readIntelFeed();

  // Accept single item or array
  const newItems = Array.isArray(incoming) ? incoming : [incoming];

  for (const item of newItems) {
    // Validate minimum fields
    if (!item.title) continue;
    items.push({
      // Required core fields (also legacy compatibility)
      id: item.id || `intel-${Date.now()}-${Math.random().toString(36).slice(2,6)}`,
      title: item.title,
      summary: item.summary || '',
      category: item.category || 'sales-lead',
      importance: item.importance || 'notable',
      source: item.source || '',
      sourceLabel: item.sourceLabel || '',

      // Legacy date fields (kept for backward compat)
      date: item.date || new Date().toISOString().split('T')[0],
      addedBy: item.addedBy || 'agent',
      ts: Date.now(),

      // Extended schema — Phase 2 marketing deliverables
      // The dashboard user reviews leads and needs all of these visible.
      sourceDate: item.sourceDate || '',
      revenueReasoning: item.revenueReasoning || '',
      nextAction: item.nextAction || '',
      redditReply: item.redditReply || '',
      subreddit: item.subreddit || '',
      leadType: item.leadType || '',
      matchedSku: item.matchedSku || null,
      // 2026-09-16 field-drop fix: these were silently dropped by POST (PUT already had them)
      // Required for the 08-07 URL-verification compliance proof rule.
      platform: item.platform || '',
      engagementLocation: item.engagementLocation || '',
      verification: item.verification || [],
      suggestedProductTitle: item.suggestedProductTitle || '',
      suggestedEtsyTitle: item.suggestedEtsyTitle || '',
      suggestedWebsiteTitle: item.suggestedWebsiteTitle || '',
      seoKeywords: item.seoKeywords || [],
      blogTopic: item.blogTopic || '',
      facebookTopic: item.facebookTopic || '',
      youtubeShortIdea: item.youtubeShortIdea || '',
      emailCampaignIdea: item.emailCampaignIdea || '',
      conversionDifficulty: item.conversionDifficulty || '',
      launchPriority: item.launchPriority || '',
    });
  }

  if (writeIntelFeed(items)) {
    res.json({ ok: true, count: items.length });
    // Notify browsers
    broadcastToBrowsers({ type: 'INTEL_UPDATED', data: { count: items.length } });
  } else {
    res.status(500).json({ ok: false, error: 'Failed to write intel feed' });
  }
});

/* DELETE /api/intel/:id — remove an intel item by id */
app.delete('/api/intel/:id', (req, res) => {
  let items = readIntelFeed();
  const before = items.length;
  items = items.filter(i => i.id !== req.params.id);
  if (items.length === before) return res.status(404).json({ error: 'Not found' });
  writeIntelFeed(items);
  res.json({ ok: true, remaining: items.length });
});

/* PUT /api/intel/:id — update (merge) an intel item by id, preserving id/ts/addedBy/date */
app.put('/api/intel/:id', (req, res) => {
  let items = readIntelFeed();
  const idx = items.findIndex(i => i.id === req.params.id);
  if (idx === -1) return res.status(404).json({ error: 'Not found' });
  const body = req.body || {};
  const mutable = ['title','summary','category','importance','source','sourceLabel','date','sourceDate','nextAction','revenueReasoning','redditReply','leadType','platform','engagementLocation','matchedSku','verification'];
  const updated = { ...items[idx] };
  for (const k of mutable) {
    if (body[k] !== undefined) updated[k] = body[k];
  }
  items[idx] = updated;
  if (writeIntelFeed(items)) {
    broadcastToBrowsers({ type: 'INTEL_UPDATED', data: { count: items.length } });
    res.json({ ok: true, item: updated });
  } else {
    res.status(500).json({ ok: false, error: 'Failed to write intel feed' });
  }
});


/* ────────────────────────────────────────────────────────────
   SOCIAL MEDIA FEED — File-backed agent suggestion store
   ──────────────────────────────────────────────────────────────
   Agents write planned post suggestions here. Dashboard shows
   them in a review queue; operator approves/rejects each one.

   JSON schema for each item:
   {
     "id":           "sp_<timestamp>",          // auto-assigned
     "platform":     "instagram",               // facebook | instagram | tiktok
     "content":      "Caption / post body",
     "hashtags":     "#tag1 #tag2",             // optional
     "firstComment": "Link in bio!",            // optional
     "imageUrl":     "https://...",             // optional - reference URL for suggested image (agent can't upload binary; user downloads/uploads manually)
     "scheduledFor": "2026-03-15T14:00",        // optional ISO datetime
     "topic":        "product launch",          // optional - context for reviewer
     "notes":        "Why I suggested this",    // optional - agent reasoning
     "suggestedBy":  "research-agent",          // which agent added it
     "status":       "pending",                 // always "pending" in the file
     "ts":           1710000000000              // epoch ms, auto-set
   }

   Agents can write directly to the file (SOCIAL_FEED_PATH)
   or POST to /api/social-feed. The dashboard polls on load
   and refreshes on SOCIAL_FEED_UPDATED WebSocket events.
   ──────────────────────────────────────────────────────────── */

const SOCIAL_FEED_PATH = process.env.SOCIAL_FEED_PATH
  || path.join(STATE_DIR, 'social-feed.json');

const CONFIRMED_POSTS_PATH = process.env.CONFIRMED_POSTS_PATH
  || path.join(STATE_DIR, 'confirmed-posts.json');

const SCHEDULED_PROMPTS_PATH = process.env.SCHEDULED_PROMPTS_PATH
  || path.join(STATE_DIR, 'scheduled-prompts.json');

/** Read scheduled prompts from disk; [] on missing/invalid file. */
function readScheduledPrompts() {
  try {
    if (!fs.existsSync(SCHEDULED_PROMPTS_PATH)) return [];
    return JSON.parse(fs.readFileSync(SCHEDULED_PROMPTS_PATH, 'utf-8')) || [];
  } catch { return []; }
}
/** Write scheduled prompts to disk; true on success, false (and logs) on error. */
function writeScheduledPrompts(prompts) {
  try { fs.writeFileSync(SCHEDULED_PROMPTS_PATH, JSON.stringify(prompts, null, 2), 'utf-8'); return true; }
  catch (e) { console.error('[ScheduledPrompts] Write error:', e.message); return false; }
}

const RECENT_SALES_PATH = process.env.RECENT_SALES_PATH
  || path.join(STATE_DIR, 'recent-sales.json');

/** Read the social feed file; returns [] if missing/unreadable. */
function readSocialFeed() {
  try {
    if (!fs.existsSync(SOCIAL_FEED_PATH)) return [];
    const raw = fs.readFileSync(SOCIAL_FEED_PATH, 'utf-8');
    const data = JSON.parse(raw);
    return Array.isArray(data) ? data : (data.items || []);
  } catch (e) {
    console.error('[SocialFeed] Read error:', e.message);
    return [];
  }
}

/** Write the social feed file; true on success, false (and logs) on error. */
function writeSocialFeed(items) {
  try {
    fs.writeFileSync(SOCIAL_FEED_PATH, JSON.stringify(items, null, 2), 'utf-8');
    return true;
  } catch (e) {
    console.error('[SocialFeed] Write error:', e.message);
    return false;
  }
}

/* GET /api/social-feed — read all pending suggestions */
app.get('/api/social-feed', (req, res) => {
  let items = readSocialFeed();
  let changed = false;
  items = items.map(item => {
    if (!item.id) { item.id = 'sp_' + Date.now() + '_' + Math.random().toString(36).slice(2,6); changed = true; }
    return item;
  });
  if (changed) writeSocialFeed(items);
  res.json({ items, source: SOCIAL_FEED_PATH, count: items.length });
});

/* POST /api/social-feed — add one or more suggestions (called by agents) */
app.post('/api/social-feed', (req, res) => {
  const incoming = req.body;
  const items = readSocialFeed();
  const toAdd = Array.isArray(incoming) ? incoming : [incoming];
  const VALID_PLATFORMS = ['facebook', 'instagram', 'tiktok', 'blog'];

  for (const item of toAdd) {
    if (!item.content) { return res.status(400).json({ error: 'content is required' }); }
    const platform = (item.platform || 'instagram').toLowerCase();
    items.push({
      id:           'sp_' + Date.now() + '_' + Math.random().toString(36).slice(2,6),
      platform:     VALID_PLATFORMS.includes(platform) ? platform : 'instagram',
      content:      item.content,
      hashtags:     item.hashtags     || '',
      firstComment: item.firstComment || '',
      imageUrl:     item.imageUrl || item.image_url || '',
      scheduledFor: item.scheduledFor || '',
      topic:        item.topic        || '',
      notes:        item.notes        || '',
      suggestedBy:  item.suggestedBy  || 'agent',
      status:       'pending',
      // optional fields for blog posts (relay-002)
      title:        item.title        || '',
      categoryId:   item.categoryId   || null,
      ts:           Date.now(),
    });
  }

  if (writeSocialFeed(items)) {
    res.json({ ok: true, count: items.length });
    broadcastToBrowsers({ type: 'SOCIAL_FEED_UPDATED', data: { count: items.length } });
  } else {
    res.status(500).json({ ok: false, error: 'Failed to write social feed' });
  }
});

/* DELETE /api/social-feed/:id — remove a suggestion (approve or reject from dashboard) */
app.delete('/api/social-feed/:id', (req, res) => {
  let items = readSocialFeed();
  const before = items.length;
  items = items.filter(i => i.id !== req.params.id);
  if (items.length === before) return res.status(404).json({ error: 'Not found' });
  writeSocialFeed(items);
  broadcastToBrowsers({ type: 'SOCIAL_FEED_UPDATED', data: { count: items.length } });
  res.json({ ok: true, remaining: items.length });
});

/* PATCH /api/social-feed/:id — update a suggestion (e.g. add title/categoryId) */
app.patch('/api/social-feed/:id', (req, res) => {
  let items = readSocialFeed();
  const idx = items.findIndex(i => i.id === req.params.id);
  if (idx === -1) return res.status(404).json({ error: 'Not found' });

  const allowed = ['title', 'categoryId', 'topic', 'notes', 'scheduledFor', 'status', 'imageUrl', 'content', 'hashtags', 'firstComment'];
  for (const k of allowed) {
    if (req.body[k] !== undefined) items[idx][k] = req.body[k];
  }

  if (writeSocialFeed(items)) {
    broadcastToBrowsers({ type: 'SOCIAL_FEED_UPDATED', data: { count: items.length } });
    res.json({ ok: true, item: items[idx] });
  } else {
    res.status(500).json({ ok: false, error: 'Failed to write social feed' });
  }
});

/* ───────────────────────────────────────────────────────────────────────────
   CONFIRMED POSTS — posts the user has explicitly confirmed for scheduled delivery
   ─────────────────────────────────────────────────────────────────────────── */

/** Read confirmed posts from disk; [] on missing/invalid file. */
function readConfirmedPosts() {
  try {
    if (!fs.existsSync(CONFIRMED_POSTS_PATH)) return [];
    return JSON.parse(fs.readFileSync(CONFIRMED_POSTS_PATH, 'utf-8')) || [];
  } catch (e) {
    console.error('[ConfirmedPosts] Read error:', e.message);
    return [];
  }
}

/** Write confirmed posts to disk; true on success, false (and logs) on error. */
function writeConfirmedPosts(posts) {
  try {
    fs.writeFileSync(CONFIRMED_POSTS_PATH, JSON.stringify(posts, null, 2), 'utf-8');
    return true;
  } catch (e) {
    console.error('[ConfirmedPosts] Write error:', e.message);
    return false;
  }
}

/* GET /api/confirmed-posts */
app.get('/api/confirmed-posts', (req, res) => {
  res.json({ posts: readConfirmedPosts() });
});

/* POST /api/confirmed-posts — confirm a post for scheduled delivery */
app.post('/api/confirmed-posts', (req, res) => {
  const incoming = req.body;
  if (!incoming || !incoming.content) {
    return res.status(400).json({ error: 'content is required' });
  }
  if (!incoming.scheduledFor) {
    return res.status(400).json({ error: 'scheduledFor is required' });
  }
  const VALID_PLATFORMS = ['facebook', 'instagram', 'blog'];
  const platform = (incoming.platform || 'facebook').toLowerCase();

  const posts = readConfirmedPosts();
  // Upsert by localId so re-confirming updates rather than duplicates
  const existingIdx = posts.findIndex(p => p.localId === String(incoming.localId || ''));
  const entry = {
    id:             existingIdx !== -1 ? posts[existingIdx].id : 'cp_' + Date.now(),
    localId:        String(incoming.localId || incoming.id || ''),
    platform:       VALID_PLATFORMS.includes(platform) ? platform : 'facebook',
    title:          incoming.title          || '',
    content:        incoming.content,
    hashtags:       incoming.hashtags       || '',
    firstComment:   incoming.firstComment   || '',
    imageUrl:       incoming.imageUrl || incoming.image_url || '',
    categoryId:     incoming.categoryId     || null,
    scheduledFor:   incoming.scheduledFor,
    status:         'confirmed',
    createdAt:      existingIdx !== -1 ? posts[existingIdx].createdAt : new Date().toISOString(),
    postedAt:       null,
    externalPostId: null,
    errorMessage:   null,
  };

  if (existingIdx !== -1) posts[existingIdx] = entry;
  else posts.push(entry);

  if (writeConfirmedPosts(posts)) {
    broadcastToBrowsers({ type: 'CONFIRMED_POST_UPDATED', data: entry });
    res.json({ ok: true, post: entry });
  } else {
    res.status(500).json({ ok: false, error: 'Failed to write confirmed posts' });
  }
});

/* DELETE /api/confirmed-posts/:id — cancel a confirmed post */
app.delete('/api/confirmed-posts/:id', (req, res) => {
  const posts = readConfirmedPosts();
  const idx = posts.findIndex(p => p.id === req.params.id || p.localId === req.params.id);
  if (idx === -1) return res.status(404).json({ error: 'Not found' });
  posts[idx].status = 'cancelled';
  writeConfirmedPosts(posts);
  broadcastToBrowsers({ type: 'CONFIRMED_POST_UPDATED', data: posts[idx] });
  res.json({ ok: true });
});

/* ── Scheduled Prompts CRUD ──────────────────────────────── */

/* GET /api/scheduled-prompts */
app.get('/api/scheduled-prompts', (req, res) => {
  res.json({ prompts: readScheduledPrompts() });
});

/* POST /api/scheduled-prompts */
app.post('/api/scheduled-prompts', (req, res) => {
  const d = req.body;
  if (!d || !d.prompt || !d.agentId) return res.status(400).json({ error: 'agentId and prompt required' });
  const prompts = readScheduledPrompts();
  const entry = {
    id:         'scp_' + Date.now(),
    name:       d.name       || 'Untitled Prompt',
    agentId:    d.agentId,
    agentName:  d.agentName  || '',
    prompt:     d.prompt,
    schedule:   d.schedule   || { type: 'recurring', days: [], time: '09:00' },
    enabled:    d.enabled !== false,
    lastRun:    null,
    lastRunAt:  null,
    lastStatus: null,
    createdAt:  new Date().toISOString(),
  };
  prompts.push(entry);
  writeScheduledPrompts(prompts);
  broadcastToBrowsers({ type: 'SCHEDULED_PROMPT_UPDATED', data: entry });
  res.json({ ok: true, prompt: entry });
});

/* PATCH /api/scheduled-prompts/:id */
app.patch('/api/scheduled-prompts/:id', (req, res) => {
  const prompts = readScheduledPrompts();
  const idx = prompts.findIndex(p => p.id === req.params.id);
  if (idx === -1) return res.status(404).json({ error: 'Not found' });
  const allowed = ['name','agentId','agentName','prompt','schedule','enabled'];
  for (const k of allowed) { if (req.body[k] !== undefined) prompts[idx][k] = req.body[k]; }
  // Reset lastRun when schedule changes so updated time fires immediately
  if (req.body.schedule) prompts[idx].lastRun = null;
  writeScheduledPrompts(prompts);
  broadcastToBrowsers({ type: 'SCHEDULED_PROMPT_UPDATED', data: prompts[idx] });
  res.json({ ok: true, prompt: prompts[idx] });
});

/* DELETE /api/scheduled-prompts/:id */
app.delete('/api/scheduled-prompts/:id', (req, res) => {
  const prompts = readScheduledPrompts();
  const idx = prompts.findIndex(p => p.id === req.params.id);
  if (idx === -1) return res.status(404).json({ error: 'Not found' });
  prompts.splice(idx, 1);
  writeScheduledPrompts(prompts);
  broadcastToBrowsers({ type: 'SCHEDULED_PROMPT_DELETED', id: req.params.id });
  res.json({ ok: true });
});

/* GET /api/wp-categories — proxy WP REST API categories for the dashboard */
app.get('/api/wp-categories', async (req, res) => {
  const { WP_SITE_URL, WP_USERNAME, WP_APP_PASSWORD } = process.env;
  if (!WP_SITE_URL || !WP_USERNAME || !WP_APP_PASSWORD) {
    return res.status(503).json({ error: 'WordPress credentials not configured' });
  }
  try {
    const { default: fetch } = await import('node-fetch');
    const credentials = Buffer.from(`${WP_USERNAME}:${WP_APP_PASSWORD}`).toString('base64');
    const url = `${WP_SITE_URL.replace(/\/$/, '')}/wp-json/wp/v2/categories?per_page=100&orderby=name&order=asc`;
    const r = await fetch(url, { headers: { Authorization: `Basic ${credentials}` } });
    if (!r.ok) return res.status(r.status).json({ error: `WP API error: ${r.status}` });
    const cats = await r.json();
    res.json(cats.map(c => ({ id: c.id, name: c.name, slug: c.slug, count: c.count })));
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

/* ───────────────────────────────────────────────────────────────────────────
   RECENT SALES — manual sale log used to inform social content suggestions
   ─────────────────────────────────────────────────────────────────────────── */

/** Read the recent-sales log; [] on missing/invalid file. */
function readRecentSales() {
  try {
    if (!fs.existsSync(RECENT_SALES_PATH)) return [];
    return JSON.parse(fs.readFileSync(RECENT_SALES_PATH, 'utf-8')) || [];
  } catch (e) {
    console.error('[RecentSales] Read error:', e.message);
    return [];
  }
}

/** Write the recent-sales log; true on success, false (and logs) on error. */
function writeRecentSales(items) {
  try {
    fs.writeFileSync(RECENT_SALES_PATH, JSON.stringify(items, null, 2), 'utf-8');
    return true;
  } catch (e) {
    console.error('[RecentSales] Write error:', e.message);
    return false;
  }
}

/* GET /api/recent-sales */
app.get('/api/recent-sales', (req, res) => {
  const items = readRecentSales();
  // Optional ?days=N filter
  const days = parseInt(req.query.days, 10) || 0;
  if (days > 0) {
    const cutoff = new Date();
    cutoff.setDate(cutoff.getDate() - days);
    return res.json({ sales: items.filter(s => new Date(s.date) >= cutoff) });
  }
  res.json({ sales: items });
});

/* POST /api/recent-sales — log a new sale */
app.post('/api/recent-sales', (req, res) => {
  const { product, qty, date, note } = req.body || {};
  if (!product) return res.status(400).json({ error: 'product is required' });
  const items = readRecentSales();
  const entry = {
    id:      'rs_' + Date.now(),
    product: product.trim(),
    qty:     parseInt(qty, 10) || 1,
    date:    date || new Date().toISOString().slice(0, 10),
    note:    (note || '').trim(),
  };
  items.unshift(entry); // newest first
  if (writeRecentSales(items)) {
    broadcastToBrowsers({ type: 'RECENT_SALES_UPDATED', data: entry });
    res.json({ ok: true, sale: entry });
  } else {
    res.status(500).json({ ok: false, error: 'Failed to write recent sales' });
  }
});

/* PATCH /api/recent-sales/:id — update fields (e.g. shipped) */
app.patch('/api/recent-sales/:id', (req, res) => {
  const items = readRecentSales();
  const i = items.findIndex(s => s.id === req.params.id);
  if (i === -1) return res.status(404).json({ error: 'Not found' });
  const allowed = ['shipped', 'product', 'qty', 'note', 'date'];
  for (const k of allowed) {
    if (req.body && k in req.body) items[i][k] = req.body[k];
  }
  writeRecentSales(items);
  broadcastToBrowsers({ type: 'RECENT_SALES_UPDATED', data: items[i] });
  res.json({ ok: true, sale: items[i] });
});

/* DELETE /api/recent-sales/:id */
app.delete('/api/recent-sales/:id', (req, res) => {
  let items = readRecentSales();
  const before = items.length;
  items = items.filter(s => s.id !== req.params.id);
  if (items.length === before) return res.status(404).json({ error: 'Not found' });
  writeRecentSales(items);
  broadcastToBrowsers({ type: 'RECENT_SALES_UPDATED', data: null });
  res.json({ ok: true });
});

/* ── GET /api/chat/history/:agentId — get chat history ── */
app.get('/api/chat/history/:agentId', (req, res) => {
  res.json({ history: STATE.chatHistories[req.params.agentId] || [] });
});

/* ── DELETE /api/chat/history/:agentId — clear chat history ── */
app.delete('/api/chat/history/:agentId', (req, res) => {
  STATE.chatHistories[req.params.agentId] = [];
  res.json({ ok: true });
});

/* ── GET /api/session-history/:sessionKey — fetch session chat history from gateway ── */
app.get('/api/session-history/*sessionKey', async (req, res) => {
  const rawKey = req.params.sessionKey;
  const sk = Array.isArray(rawKey) ? rawKey.join('/') : rawKey;
  if (!sk) return res.status(400).json({ error: 'sessionKey required' });
  if (!STATE.connected) return res.status(503).json({ error: 'Gateway not connected' });

  // Always pull pendingInputs (queued user messages) from chat.history FIRST,
  // in its own try/catch so a failure there never breaks the main response.
  let pendingInputs = null;
  try {
    const ph = await gwRpc('chat.history', { sessionKey: sk });
    pendingInputs = (ph && ph.pendingInputs) || null;
  } catch (errPh) {
    console.log(`[Session] chat.history pendingInputs lookup failed for ${sk}: ${errPh.message}`);
  }

  try {
    // Try sessions.get RPC — returns session details including message history
    const result = await gwRpc('sessions.get', { sessionKey: sk });
    // Normalize: history may be at result.messages, result.history, or result.log
    const messages = result.messages || result.history || result.log || [];
    console.log(`[Session] Got history for ${sk}: ${messages.length} messages, keys: [${Object.keys(result).join(',')}]`);
    if (pendingInputs !== null) {
      res.json({ ok: true, sessionKey: sk, messages, raw: result, pendingInputs });
    } else {
      res.json({ ok: true, sessionKey: sk, messages, raw: result });
    }
  } catch (err) {
    console.log(`[Session] sessions.get failed for ${sk}: ${err.message}, trying chat.history…`);
    // Fallback: try chat.history RPC
    try {
      const result2 = await gwRpc('chat.history', { sessionKey: sk });
      const messages = result2.messages || result2.history || result2.log || [];
      console.log(`[Session] chat.history for ${sk}: ${messages.length} messages, keys: [${Object.keys(result2).join(',')}]`);
      if (pendingInputs !== null) {
        res.json({ ok: true, sessionKey: sk, messages, raw: result2, pendingInputs });
      } else {
        res.json({ ok: true, sessionKey: sk, messages, raw: result2 });
      }
    } catch (err2) {
      console.log(`[Session] chat.history also failed: ${err2.message}`);
      // Last resort: return whatever we have in local chat histories
      // Session key format: agent:<agentId>:main → extract agentId
      const match = sk.match(/^agent:([^:]+):/);
      const agentId = match ? match[1] : null;
      const local = agentId ? (STATE.chatHistories[agentId] || []) : [];
      const payload = { ok: false, sessionKey: sk, messages: local, error: `${err.message} / ${err2.message}`, source: 'local' };
      if (pendingInputs !== null) payload.pendingInputs = pendingInputs;
      res.json(payload);
    }
  }
});

/* ────────────────────────────────────────────────────────────
   BACKWARD-COMPAT: Legacy MC server routes
   The original mission-control.html pings /mc/status.
   ──────────────────────────────────────────────────────────── */
app.get('/mc/status', (req, res) => {
  res.json({ ok: true, relay: true, gateway: STATE.connected });
});

/* ── GET /api/diag — full diagnostic dump ── */
/* ────────────────────────────────────────────────────────────
   EXPENSES — OVERHEAD
   ──────────────────────────────────────────────────────────── */
const OVERHEAD_PATH  = process.env.OVERHEAD_PATH  || path.join(STATE_DIR, 'expenses-overhead.json');
const SELLING_PATH   = process.env.SELLING_PATH   || path.join(STATE_DIR, 'expenses-selling.json');
const MATERIALS_PATH = process.env.MATERIALS_PATH || path.join(STATE_DIR, 'material-costs.json');

/** Parse a JSON file, returning defaultVal when missing or invalid. */
function readJsonFile(filePath, defaultVal) {
  try { return JSON.parse(fs.readFileSync(filePath, 'utf8')); }
  catch { return defaultVal; }
}
/** Write data as pretty-printed JSON (2-space indent). Throws on write error. */
function writeJsonFile(filePath, data) {
  fs.writeFileSync(filePath, JSON.stringify(data, null, 2));
}

app.get('/api/expenses/overhead', (req, res) => {
  const data = readJsonFile(OVERHEAD_PATH, []);
  res.json({ entries: data });
});
app.post('/api/expenses/overhead', (req, res) => {
  const data = readJsonFile(OVERHEAD_PATH, []);
  const entry = { id: crypto.randomUUID(), ...req.body };
  data.push(entry);
  writeJsonFile(OVERHEAD_PATH, data);
  res.json(entry);
});
app.put('/api/expenses/overhead/:id', (req, res) => {
  const data = readJsonFile(OVERHEAD_PATH, []);
  const i = data.findIndex(e => e.id === req.params.id);
  if (i < 0) return res.status(404).json({ error: 'Not found' });
  data[i] = { ...data[i], ...req.body };
  writeJsonFile(OVERHEAD_PATH, data);
  res.json(data[i]);
});
app.delete('/api/expenses/overhead/:id', (req, res) => {
  let data = readJsonFile(OVERHEAD_PATH, []);
  data = data.filter(e => e.id !== req.params.id);
  writeJsonFile(OVERHEAD_PATH, data);
  res.json({ ok: true });
});

/* ────────────────────────────────────────────────────────────
   EXPENSES — SELLING COSTS
   ──────────────────────────────────────────────────────────── */
app.get('/api/expenses/selling', (req, res) => {
  const data = readJsonFile(SELLING_PATH, []);
  res.json({ entries: data });
});
app.post('/api/expenses/selling', (req, res) => {
  const data = readJsonFile(SELLING_PATH, []);
  const entry = { id: crypto.randomUUID(), ...req.body };
  data.push(entry);
  writeJsonFile(SELLING_PATH, data);
  res.json(entry);
});
app.put('/api/expenses/selling/:id', (req, res) => {
  const data = readJsonFile(SELLING_PATH, []);
  const i = data.findIndex(e => e.id === req.params.id);
  if (i < 0) return res.status(404).json({ error: 'Not found' });
  data[i] = { ...data[i], ...req.body };
  writeJsonFile(SELLING_PATH, data);
  res.json(data[i]);
});
app.delete('/api/expenses/selling/:id', (req, res) => {
  let data = readJsonFile(SELLING_PATH, []);
  data = data.filter(e => e.id !== req.params.id);
  writeJsonFile(SELLING_PATH, data);
  res.json({ ok: true });
});

/* ────────────────────────────────────────────────────────────
   MATERIAL COSTS
   ──────────────────────────────────────────────────────────── */
app.get('/api/material-costs', (req, res) => {
  res.json(readJsonFile(MATERIALS_PATH, { products: [] }));
});
app.post('/api/material-costs/product', (req, res) => {
  const data = readJsonFile(MATERIALS_PATH, { products: [] });
  const { name } = req.body;
  if (!name) return res.status(400).json({ error: 'name required' });
  if (!data.products.find(p => p.name.trim() === name.trim())) {
    data.products.push({ name, materials: [] });
    writeJsonFile(MATERIALS_PATH, data);
  }
  res.json({ ok: true });
});
app.delete('/api/material-costs/product/:name', (req, res) => {
  const data = readJsonFile(MATERIALS_PATH, { products: [] });
  data.products = data.products.filter(p => p.name.trim() !== req.params.name.trim());
  writeJsonFile(MATERIALS_PATH, data);
  res.json({ ok: true });
});
app.put('/api/material-costs/product/:name/material', (req, res) => {
  const data = readJsonFile(MATERIALS_PATH, { products: [] });
  const p = data.products.find(p => p.name.trim() === req.params.name.trim());
  if (!p) return res.status(404).json({ error: 'Product not found' });
  const line = { id: crypto.randomUUID(), ...req.body };
  p.materials.push(line);
  writeJsonFile(MATERIALS_PATH, data);
  res.json(line);
});
app.delete('/api/material-costs/product/:name/material/:id', (req, res) => {
  const data = readJsonFile(MATERIALS_PATH, { products: [] });
  const p = data.products.find(p => p.name.trim() === req.params.name.trim());
  if (!p) return res.status(404).json({ error: 'Product not found' });
  p.materials = p.materials.filter(m => m.id !== req.params.id);
  writeJsonFile(MATERIALS_PATH, data);
  res.json({ ok: true });
});
app.get('/api/material-costs/export', (req, res) => {
  const data = readJsonFile(MATERIALS_PATH, { products: [] });
  const rows = ['product_name,material,unit_cost,qty_used,unit,total_cost,notes,purchase_url'];
  (data.products || []).forEach(p => {
    (p.materials || []).forEach(m => {
      const total = (m.unitCost * m.qtyUsed).toFixed(4);
      const csvRow = [p.name, m.material, m.unitCost, m.qtyUsed, m.unit||'pcs', total, m.notes||'', m.purchaseUrl||'']
        .map(v => `"${String(v).replace(/"/g,'""')}"`).join(',');
      rows.push(csvRow);
    });
  });
  res.setHeader('Content-Type', 'text/csv');
  res.setHeader('Content-Disposition', 'attachment; filename="material-costs.csv"');
  res.send(rows.join('\n'));
});
app.post('/api/material-costs/import', express.text({ type: '*/*' }), (req, res) => {
  const lines = req.body.trim().split('\n');
  const header = lines[0].split(',').map(h => h.replace(/^"|"$/g,'').trim());
  const data = readJsonFile(MATERIALS_PATH, { products: [] });
  lines.slice(1).forEach(line => {
    if (!line.trim()) return;
    const vals = line.match(/("(?:[^"]|"")*"|[^,]*)/g).map(v => v.replace(/^"|"$/g,'').replace(/""/g,'"'));
    const row = {};
    header.forEach((h, i) => row[h] = vals[i] || '');
    const pName = row['product_name'];
    if (!pName) return;
    let p = data.products.find(p => p.name === pName);
    if (!p) { p = { name: pName, materials: [] }; data.products.push(p); }
    p.materials.push({
      id: crypto.randomUUID(),
      material:    row['material'] || '',
      unitCost:    parseFloat(row['unit_cost']) || 0,
      qtyUsed:     parseFloat(row['qty_used'])  || 0,
      unit:        row['unit'] || 'pcs',
      notes:       row['notes'] || '',
      purchaseUrl: row['purchase_url'] || '',
    });
  });
  writeJsonFile(MATERIALS_PATH, data);
  res.json({ ok: true });
});

app.get('/api/diag', (req, res) => {
  res.json({
    relay: {
      uptime: process.uptime(),
      startTime: relayStartTime,
      port: CFG.RELAY_PORT,
    },
    gateway: {
      url: GW_WS_URL,
      connected: STATE.connected,
      error: STATE.connectError,
      wsState: gwWs ? ['CONNECTING','OPEN','CLOSING','CLOSED'][gwWs.readyState] : 'null',
    },
    browsers: {
      total: browserClients.size,
      open: [...browserClients].filter(ws => ws.readyState === WebSocket.OPEN).length,
    },
    pendingChats: {
      count: pendingChatStreams.size,
      sessions: [...pendingChatStreams.keys()],
    },
    events: {
      total: STATE.events.length,
      lastChat: STATE.events.filter(e => e.event === 'chat').slice(-1)[0] || null,
      chatEventLogCount: STATE._chatEvtLogCount || 0,
    },
    health: STATE.health ? 'present' : 'null',
    sessions: Array.isArray(STATE.sessions) ? STATE.sessions.length : 0,
    presence: Array.isArray(STATE.presence) ? STATE.presence.length : 0,
  });
});

/* /mc/data — server-side persistence for dashboard state */
const DASHBOARD_STORE_PATH = process.env.DASHBOARD_STORE_PATH || path.join(STATE_DIR, 'dashboard-store.json');

/** Read the dashboard state store ({} when missing/invalid). */
function readDashboardStore() {
  try { return JSON.parse(fs.readFileSync(DASHBOARD_STORE_PATH, 'utf8')); }
  catch { return {}; }
}
/** Write the dashboard state store as pretty-printed JSON. */
function writeDashboardStore(data) {
  fs.writeFileSync(DASHBOARD_STORE_PATH, JSON.stringify(data, null, 2));
}

app.get('/mc/data', (req, res) => {
  const data = readDashboardStore();
  res.json({ ok: true, data });
});
app.post('/mc/data', (req, res) => {
  const incoming = req.body || {};
  const existing = readDashboardStore();
  // Merge incoming over existing (incoming wins)
  const merged = { ...existing, ...incoming, _savedAt: Date.now() };
  writeDashboardStore(merged);
  res.json({ ok: true });
});
app.post('/mc/activity', (req, res) => {
  res.json({ ok: true });
});

/* ────────────────────────────────────────────────────────────
   APPROVAL QUEUE ROUTES
   Scans workspace-* dirs in the parent of the dashboard
   directory for per-agent APPROVAL_QUEUE file queues.
   ──────────────────────────────────────────────────────────── */

const WORKSPACE_BASE = process.env.WORKSPACE_BASE_PATH || path.join(__dirname, '..', '..');

function discoverAgentQueues() {
  const queues = [];
  let entries;
  try { entries = fs.readdirSync(WORKSPACE_BASE, { withFileTypes: true }); }
  catch { return queues; }

  for (const entry of entries) {
    if (!entry.isDirectory()) continue;
    const dirName = entry.name;
    if (dirName !== 'workspace' && !dirName.startsWith('workspace-')) continue;
    const queuePath = path.join(WORKSPACE_BASE, dirName, 'APPROVAL_QUEUE');
    if (!fs.existsSync(queuePath)) continue;
    const agentId = dirName === 'workspace' ? 'main' : dirName.slice('workspace-'.length);
    const displayName = agentId.charAt(0).toUpperCase() + agentId.slice(1);
    queues.push({ agentId, displayName, dirName, queuePath });
  }
  return queues;
}

function safeFilename(name) {
  // Reject path traversal or directory separators
  return typeof name === 'string' && name.length > 0 && !name.includes('/') && !name.includes('\\') && !name.includes('..');
}

/* GET /api/approval-queues — list all agents and their queue files */
app.get('/api/approval-queues', (req, res) => {
  const queues = discoverAgentQueues();
  const result = queues.map(q => {
    let files = [];
    try {
      files = fs.readdirSync(q.queuePath, { withFileTypes: true })
        .filter(e => e.isFile())
        .map(e => {
          const fPath = path.join(q.queuePath, e.name);
          const stat = fs.statSync(fPath);
          return { name: e.name, size: stat.size, mtime: stat.mtimeMs };
        });
    } catch { /* empty */ }
    return { agentId: q.agentId, displayName: q.displayName, files };
  });
  // Include the gateway's default agent id so the client can match 'main' workspace
  // to the real agent entry without guessing
  const defaultAgent = STATE.agents.find(a => a.default);
  res.json({ queues: result, defaultAgentId: defaultAgent ? defaultAgent.id : null });
});

/* GET /api/approval-queues/:agentId/files/:filename — read file content */
app.get('/api/approval-queues/:agentId/files/:filename', (req, res) => {
  if (!safeFilename(req.params.filename)) return res.status(400).json({ error: 'Invalid filename' });
  const queues = discoverAgentQueues();
  const q = queues.find(x => x.agentId === req.params.agentId);
  if (!q) return res.status(404).json({ error: 'Agent not found' });
  const fPath = path.join(q.queuePath, req.params.filename);
  if (!fs.existsSync(fPath)) return res.status(404).json({ error: 'File not found' });
  const ext = path.extname(req.params.filename).toLowerCase();
  if (['.png', '.jpg', '.jpeg', '.gif', '.webp'].includes(ext)) {
    return res.sendFile(fPath);
  }
  try {
    const content = fs.readFileSync(fPath, 'utf8');
    res.json({ content });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

/* POST /api/approval-queues/:agentId/files/:filename — create/update file */
app.post('/api/approval-queues/:agentId/files/:filename', (req, res) => {
  if (!safeFilename(req.params.filename)) return res.status(400).json({ error: 'Invalid filename' });
  const queues = discoverAgentQueues();
  const q = queues.find(x => x.agentId === req.params.agentId);
  if (!q) return res.status(404).json({ error: 'Agent not found' });
  const content = req.body?.content ?? '';
  if (typeof content !== 'string') return res.status(400).json({ error: 'content must be a string' });
  const fPath = path.join(q.queuePath, req.params.filename);
  try {
    fs.writeFileSync(fPath, content, 'utf8');
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

/* PATCH /api/approval-queues/:agentId/files/:filename — rename file */
app.patch('/api/approval-queues/:agentId/files/:filename', (req, res) => {
  if (!safeFilename(req.params.filename)) return res.status(400).json({ error: 'Invalid filename' });
  const newName = req.body?.newName;
  if (!safeFilename(newName)) return res.status(400).json({ error: 'Invalid new filename' });
  const queues = discoverAgentQueues();
  const q = queues.find(x => x.agentId === req.params.agentId);
  if (!q) return res.status(404).json({ error: 'Agent not found' });
  const oldPath = path.join(q.queuePath, req.params.filename);
  const newPath = path.join(q.queuePath, newName);
  if (!fs.existsSync(oldPath)) return res.status(404).json({ error: 'File not found' });
  try {
    fs.renameSync(oldPath, newPath);
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

/* DELETE /api/approval-queues/:agentId/files/:filename — delete file */
app.delete('/api/approval-queues/:agentId/files/:filename', (req, res) => {
  if (!safeFilename(req.params.filename)) return res.status(400).json({ error: 'Invalid filename' });
  const queues = discoverAgentQueues();
  const q = queues.find(x => x.agentId === req.params.agentId);
  if (!q) return res.status(404).json({ error: 'Agent not found' });
  const fPath = path.join(q.queuePath, req.params.filename);
  if (!fs.existsSync(fPath)) return res.status(404).json({ error: 'File not found' });
  try {
    fs.unlinkSync(fPath);
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

/* GET /api/approval-queues/:agentId/open-folder — open the queue folder in the OS file explorer */
app.get('/api/approval-queues/:agentId/open-folder', (req, res) => {
  const queues = discoverAgentQueues();
  const q = queues.find(x => x.agentId === req.params.agentId);
  if (!q) return res.status(404).json({ error: 'Agent not found' });
  const folderPath = q.queuePath;
  if (!fs.existsSync(folderPath)) return res.status(404).json({ error: 'Folder not found' });
  const cmd = process.platform === 'win32'
    ? `explorer "${folderPath}"`
    : process.platform === 'darwin'
      ? `open "${folderPath}"`
      : `xdg-open "${folderPath}"`;
  exec(cmd, (err) => {
    if (err) return res.status(500).json({ error: err.message });
    res.json({ ok: true });
  });
});

/* ────────────────────────────────────────────────────────────
   BACKWARD-COMPAT ROUTES
   The Command Center tab (existing) calls /openclaw/* routes.
   These map to the same real functionality.
   ──────────────────────────────────────────────────────────── */

/* GET /openclaw/status — used by OC.checkStatus() in Command Center */
app.get('/openclaw/status', async (req, res) => {
  res.json({ reachable: STATE.connected, wsConnected: STATE.connected });
});

/* GET /openclaw/agents — used by OC.loadAgents() */
app.get('/openclaw/agents', (req, res) => {
  res.json({ agents: STATE.agents });
});

/* POST /openclaw/chat — used by sendChatMessage() in Command Center */
app.post('/openclaw/chat', async (req, res) => {
  const { agentId, message, sessionKey } = req.body;
  console.log(`[Chat] /openclaw/chat — agent: ${agentId}, msg: "${(message||'').slice(0,50)}"`);
  if (!agentId || !message) {
    return res.status(400).json({ error: 'agentId and message required' });
  }
  if (!STATE.connected) {
    return res.status(503).json({ error: 'Gateway not connected' });
  }

  // Always construct proper OpenClaw session key format: agent:<agentId>:<label>
  // Honour the request's sessionKey when it is a valid agent key; otherwise default to agent:<agentId>:main
  const sk = (sessionKey && /^agent:[^:]+:.+/.test(sessionKey)) ? sessionKey : `agent:${agentId}:main`;

  // Open SSE stream
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    'Connection': 'keep-alive',
  });

  try {
    const chatTimeout = setTimeout(() => {
      if (pendingChatStreams.has(sk)) {
        console.log(`[Chat] ⏰ Timeout for ${sk}`);
        res.write(`data: ${JSON.stringify({ type: 'error', error: 'Chat response timeout (600s)' })}\n\n`);
        res.end();
        pendingChatStreams.delete(sk);
      }
    }, 600000);

    pendingChatStreams.set(sk, { res, agentId, fullText: '', timeout: chatTimeout });

    console.log(`[Chat] → chat.send (session: ${sk})`);
    const idempotencyKey = `mc-${Date.now()}-${Math.random().toString(36).slice(2,8)}`;
    const result = await gwRpc('chat.send', {
      sessionKey: sk,
      message: message,
      idempotencyKey,
    });
    console.log(`[Chat] ← chat.send ack: ${JSON.stringify(result)}`);
    console.log(`[Chat] Waiting for events on sk="${sk}", pending count: ${pendingChatStreams.size}`);

    // Handle client disconnect
    req.on('close', () => {
      if (pendingChatStreams.has(sk)) {
        clearTimeout(pendingChatStreams.get(sk).timeout);
        pendingChatStreams.delete(sk);
        console.log(`[Chat] Client disconnected for ${sk}`);
      }
    });

  } catch (err) {
    console.error(`[Chat] RPC error:`, err.message);
    pendingChatStreams.delete(sk);
    res.write(`data: ${JSON.stringify({ type: 'error', error: err.message })}\n\n`);
    res.end();
  }
});

/* ────────────────────────────────────────────────────────────
   EMBED IFRAME PROXY
   n8n sends X-Frame-Options headers on webhook responses which
   block iframing. This proxy fetches the page and serves it
   without those headers.
   ──────────────────────────────────────────────────────────── */
const EMBED_URL = process.env.EMBED_URL || '';

app.get('/embed', async (req, res) => {
  if (!EMBED_URL) {
    return res.status(503).send(`<html><body style="background:#0a0a0f;color:#888;font-family:system-ui;display:flex;align-items:center;justify-content:center;height:100vh;margin:0">
      <div style="text-align:center">
        <div style="font-size:2rem;margin-bottom:.5rem">⚙️</div>
        <div>External dashboard not configured</div>
        <div style="font-size:.8rem;color:#555;margin-top:.3rem">Set EMBED_URL in relay/.env to enable this iframe proxy.</div>
      </div>
    </body></html>`);
  }
  try {
    const upstream = await fetch(EMBED_URL, {
      headers: { 'Accept': 'text/html,*/*' },
      redirect: 'follow',
    });

    // Copy status
    res.status(upstream.status);

    // Copy headers EXCEPT the ones that block framing
    const skipHeaders = new Set([
      'x-frame-options',
      'content-security-policy',
      'content-security-policy-report-only',
    ]);
    for (const [key, value] of upstream.headers) {
      if (!skipHeaders.has(key.toLowerCase())) {
        res.setHeader(key, value);
      }
    }

    // Stream body through
    const body = await upstream.text();

    // Rewrite any relative URLs to point back to the n8n server
    // (stylesheets, scripts, images that use relative paths)
    const rewritten = body
      .replace(/(href|src|action)="\/(?!\/)/g, `$1="${new URL(EMBED_URL).origin}/`)
      .replace(/(href|src|action)='\/(?!\/)/g, `$1='${new URL(EMBED_URL).origin}/`);

    res.send(rewritten);
  } catch (err) {
    res.status(502).send(`<html><body style="background:#0a0a0f;color:#888;font-family:system-ui;display:flex;align-items:center;justify-content:center;height:100vh;margin:0">
      <div style="text-align:center">
        <div style="font-size:2rem;margin-bottom:.5rem">⚠️</div>
        <div>Could not reach the external dashboard</div>
        <div style="font-size:.8rem;color:#555;margin-top:.3rem">${err.message}</div>
        <div style="font-size:.75rem;color:#444;margin-top:.5rem">URL: ${EMBED_URL}</div>
      </div>
    </body></html>`);
  }
});

/* Proxy sub-resources (CSS, JS, images) from n8n */
app.get('/embed-asset/*assetPath', async (req, res) => {
  if (!EMBED_URL) {
    return res.status(503).json({ error: 'Set EMBED_URL in .env to enable the external dashboard proxy.' });
  }
  const rawPath = req.params.assetPath;
  const assetPath = Array.isArray(rawPath) ? rawPath.join('/') : rawPath;
  const assetUrl = `${new URL(EMBED_URL).origin}/${assetPath}`;
  try {
    const upstream = await fetch(assetUrl);
    res.status(upstream.status);
    for (const [key, value] of upstream.headers) {
      if (!['x-frame-options', 'content-security-policy'].includes(key.toLowerCase())) {
        res.setHeader(key, value);
      }
    }
    const buf = Buffer.from(await upstream.arrayBuffer());
    res.send(buf);
  } catch (err) {
    res.status(502).send('Asset fetch failed');
  }
});

/* ────────────────────────────────────────────────────────────
   WORLD NEWS RELAY DATA LAYER (additive — no existing routes changed)
   Endpoints:
     GET  /api/world/news?source=&category=&all=1&limit=
     GET  /api/world/streams?slot=
     GET  /api/world/brief
     POST /api/world/sources  {id, enabled} — persist toggle in world-sources.json
   (markets/weather/geocoding intentionally skipped in this pass.)
   ──────────────────────────────────────────────────────────── */
const WORLD_SOURCES_PATH = process.env.WORLD_SOURCES_PATH || path.join(STATE_DIR, 'world-sources.json');
const WORLD_UA = 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36';

/* Seed the state dir's world-sources.json from the shipped copy when missing. */
function ensureWorldSourcesSeed() {
  try {
    fs.mkdirSync(STATE_DIR, { recursive: true });
    if (!fs.existsSync(WORLD_SOURCES_PATH)) {
      const seed = path.join(__dirname, 'world-sources.json');
      if (fs.existsSync(seed)) {
        fs.copyFileSync(seed, WORLD_SOURCES_PATH);
        console.log(`[State] Seeded ${WORLD_SOURCES_PATH} from shipped world-sources.json`);
      }
    }
  } catch (e) {
    console.warn(`[State] world-sources seed failed: ${e.message}`);
  }
}
ensureWorldSourcesSeed();

/** Load world feed sources from disk; falls back to defaults on missing/invalid file. */
function loadWorldSources() {
  try {
    const raw = JSON.parse(fs.readFileSync(WORLD_SOURCES_PATH, 'utf-8'));
    return {
      NEWS_SOURCES: Array.isArray(raw.NEWS_SOURCES) ? raw.NEWS_SOURCES : [],
      STREAMS: Array.isArray(raw.STREAMS) ? raw.STREAMS : [],
    };
  } catch (err) {
    console.warn(`[World] world-sources.json load failed: ${err.message}`);
    return { NEWS_SOURCES: [], STREAMS: [] };
  }
}

/** Save world feed sources to disk; returns true/false for write success. */
function saveWorldSources(data) {
  try {
    fs.writeFileSync(WORLD_SOURCES_PATH, JSON.stringify(data, null, 2) + '\n', 'utf-8');
    return true;
  } catch (err) {
    console.error(`[World] world-sources.json save failed: ${err.message}`);
    return false;
  }
}

// In-memory caches only (no disk persistence)
const WORLD_CACHE = new Map(); // key -> { at:number, data:any }

/** Cache lookup — returns the stored value when younger than ttlMs, else null. */
function worldCacheGet(key, ttlMs) {
  const hit = WORLD_CACHE.get(key);
  if (hit && Date.now() - hit.at < ttlMs) return hit.data;
  return null;
}

/** Cache store — saves data under key with a fresh timestamp for TTL checks. */
function worldCacheSet(key, data) {
  WORLD_CACHE.set(key, { at: Date.now(), data });
  return data;
}

async function worldFetch(url, opts = {}) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), opts.timeoutMs || 8000);
  try {
    const res = await fetch(url, {
      redirect: 'follow',
      signal: controller.signal,
      headers: Object.assign({ 'User-Agent': WORLD_UA, 'Accept': '*/*' }, opts.headers || {}),
    });
    if (!res.ok) throw new Error(`HTTP ${res.status} for ${url}`);
    return res;
  } finally {
    clearTimeout(timer);
  }
}

// Tiny RSS/Atom-ish parser — no deps. Extract <item> blocks; pull title/link/pubDate.
function parseRssXml(xml) {
  const items = [];
  const clean = (s) => {
    let t = String(s || '')
      .replace(/^<!\[CDATA\[([\s\S]*?)\]\]>$/g, '$1')
      .replace(/<[^>]*>/g, ' ')
      .replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>')
      .replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&apos;/g, "'")
      .replace(/\s+/g, ' ')
      .trim();
    return t;
  };
  const tag = (block, name) => {
    const re = new RegExp(`<${name}[^>]*>([\\s\\S]*?)<\\/${name}>`, 'i');
    const m = block.match(re);
    return m ? m[1] : '';
  };
  // <item> blocks (RSS)
  let re = /<item[\s\S]*?<\/item>/gi;
  let blocks = xml.match(re);
  // Fallback: Atom <entry> blocks
  if (!blocks || !blocks.length) {
    blocks = xml.match(/<entry[\s\S]*?<\/entry>/gi) || [];
  }
  for (const block of blocks) {
    const title = clean(tag(block, 'title'));
    if (!title) continue;
    let link = clean(tag(block, 'link'));
    if (!link) {
      const lm = block.match(/<link[^>]*href="([^"]+)"/i);
      if (lm) link = lm[1];
    }
    const published = clean(tag(block, 'pubDate')) || clean(tag(block, 'published')) || clean(tag(block, 'updated'));
    items.push({ title, link, published });
  }
  return items;
}

async function worldFetchSource(src, limit) {
  const cacheKey = `news:${src.id}`;
  const cached = worldCacheGet(cacheKey, 5 * 60 * 1000); // 5-min per-source cache
  if (cached) return cached;
  const res = await worldFetch(src.url);
  const xml = await res.text();
  const parsed = parseRssXml(xml);
  const rows = parsed.map((it) => ({
    title: it.title,
    link: it.link,
    source: src.id,
    sourceName: src.name,
    published: it.published,
    category: src.category,
  })).slice(0, limit || 40);
  return worldCacheSet(cacheKey, rows);
}

function dedupeByTitle(items) {
  const seen = new Set();
  const out = [];
  for (const it of items) {
    const key = String(it.title || '').toLowerCase().replace(/\s+/g, ' ').trim();
    if (!key || seen.has(key)) continue;
    seen.add(key);
    out.push(it);
  }
  return out;
}

async function worldGetNews({ source, category, all, limit }) {
  const { NEWS_SOURCES } = loadWorldSources();
  const maxItems = Math.min(parseInt(limit, 10) || 40, 200);
  let targets = NEWS_SOURCES.filter((s) => s.enabled !== false);
  if (source) {
    // Explicit ?source= wins, but only serve enabled sources unless all=1 is passed too.
    targets = NEWS_SOURCES.filter((s) => s.id === source);
    if (all !== '1') targets = targets.filter((s) => s.enabled !== false);
  } else if (category) {
    targets = NEWS_SOURCES.filter((s) => s.category === category && s.enabled !== false);
  }
  // else: enabled sources only (all=1 is the default-branch equivalent of no category/source filter)

  const results = await Promise.all(
    targets.map(async (s) => {
      try {
        return await worldFetchSource(s, maxItems);
      } catch (err) {
        console.warn(`[World] news source ${s.id} failed: ${err.message}`);
        return { error: err.message };
      }
    })
  );
  const errors = [];
  const items = [];
  for (const r of results) {
    if (Array.isArray(r)) items.push(...r);
    else if (r && r.error) errors.push(r);
  }
  return {
    ok: true,
    items: dedupeByTitle(items).slice(0, maxItems),
    ...(errors.length ? { error: `${errors.length}/${targets.length} source(s) failed` } : {}),
    updatedAt: new Date().toISOString(),
  };
}

/* HLS slots are identified by sourceType:'hls' or an .m3u8 url. */
function worldIsHlsSlot(slot) {
  return !!(slot && (slot.sourceType === 'hls' || String(slot.url || '').toLowerCase().includes('.m3u8')));
}

async function worldProbeStream(slot, timeoutMs = 4000) {
  // Returns { slot, label, kind, city, youtubeId, channelId, url, sourceType, embedType, embedUrl, live, checkedAt }
  if (worldIsHlsSlot(slot)) {
    const hlsBase = {
      slot: slot.slot,
      label: slot.label,
      kind: slot.kind,
      city: slot.city || null,
      youtubeId: null,
      channelId: null,
      url: String(slot.url || ''),
      sourceType: 'hls',
      embedType: 'hls',
      embedUrl: String(slot.url || ''),
      live: false,
      checkedAt: new Date().toISOString(),
    };
    const cacheKey = `stream:${slot.slot}`;
    const hit = worldCacheGet(cacheKey, 2 * 60 * 1000); // 2-min cache
    if (hit) return hit;
    try {
      const res = await worldFetch(hlsBase.embedUrl, { timeoutMs, method: 'GET' });
      await res.text(); // drain body so the connection is released
      return worldCacheSet(cacheKey, Object.assign(hlsBase, { live: true }));
    } catch (err) {
      console.warn(`[World] HLS probe ${slot.slot} failed: ${err.message}`);
      return worldCacheSet(cacheKey, Object.assign(hlsBase, { live: false, error: err.message }));
    }
  }
  const base = {
    slot: slot.slot,
    label: slot.label,
    kind: slot.kind,
    city: slot.city || null,
    youtubeId: slot.youtubeId || null,
    channelId: slot.channelId || null,
    embedType: 'youtube',
    embedUrl: slot.channelId
      ? `https://www.youtube.com/embed/live_stream?channel=${encodeURIComponent(slot.channelId)}`
      : (slot.youtubeId ? `https://www.youtube.com/embed/${encodeURIComponent(slot.youtubeId)}` : null),
    live: false,
    checkedAt: new Date().toISOString(),
  };
  if (!slot.youtubeId) return base; // channel-only or unlisted: no direct live probe in v1
  const cacheKey = `stream:${slot.slot}`;
  const hit = worldCacheGet(cacheKey, 2 * 60 * 1000); // 2-min cache
  if (hit) return hit;
  try {
    const res = await worldFetch(`https://www.youtube.com/watch?v=${encodeURIComponent(slot.youtubeId)}`, { timeoutMs });
    const html = await res.text();
    const live = /"isLive":\s*true/.test(html);
    return worldCacheSet(cacheKey, Object.assign(base, { live }));
  } catch (err) {
    console.warn(`[World] stream probe ${slot.slot} failed: ${err.message}`);
    return worldCacheSet(cacheKey, Object.assign(base, { live: false, error: err.message }));
  }
}

async function worldGetStreams(slotId, opts = {}) {
  const { STREAMS } = loadWorldSources();
  const checkedAt = new Date().toISOString();
  const enabledOnly = opts.enabledOnly === true;

  // Single-slot mode: probe exactly one stream.
  if (slotId) {
    const slot = STREAMS.find((s) => s.slot === slotId);
    if (!slot) return { ok: false, error: `unknown slot: ${slotId}`, updatedAt: checkedAt };
    if (enabledOnly && slot.enabled === false) {
      return { ok: false, error: `unknown slot: ${slotId}`, updatedAt: checkedAt };
    }
    const row = await worldProbeStream(slot);
    row.enabled = slot.enabled !== false;
    return { ok: true, streams: [row], updatedAt: checkedAt };
  }

  // Lazy cold path: never probe everything. Use cached rows where available and
  // probe at most 3 uncached slots concurrently (short timeout). Others return
  // live:null meaning "not probed yet — call with ?slot=<id> to force a check".
  const out = [];
  let probes = 0;
  for (const slot of STREAMS) {
    if (enabledOnly && slot.enabled === false) continue; // ?enabled=1 → only enabled slots
    const enabled = slot.enabled !== false; // default true; missing field = enabled
    const cached = worldCacheGet(`stream:${slot.slot}`, 2 * 60 * 1000);
    if (cached) {
      out.push(Object.assign({}, cached, { enabled }));
    } else if (probes < 3) {
      probes++;
      const row = await worldProbeStream(slot, 3000);
      row.enabled = enabled;
      out.push(row);
    } else {
      out.push(Object.assign({}, {
        slot: slot.slot, label: slot.label, kind: slot.kind, city: slot.city || null,
        youtubeId: slot.youtubeId || null, channelId: slot.channelId || null,
        ...(worldIsHlsSlot(slot) ? { url: String(slot.url || ''), sourceType: 'hls', embedType: 'hls', embedUrl: String(slot.url || '') } : { embedType: 'youtube' }),
        embedUrl: worldIsHlsSlot(slot) ? String(slot.url || '') : (slot.channelId
          ? `https://www.youtube.com/embed/live_stream?channel=${encodeURIComponent(slot.channelId)}`
          : (slot.youtubeId ? `https://www.youtube.com/embed/${encodeURIComponent(slot.youtubeId)}` : null)),
        live: null, enabled, checkedAt,
      }));
    }
  }
  return { ok: true, streams: out, updatedAt: checkedAt };
}

app.get('/api/world/news', async (req, res) => {
  try {
    const out = await worldGetNews({
      source: req.query.source,
      category: req.query.category,
      all: req.query.all,
      limit: req.query.limit,
    });
    res.json(out);
  } catch (err) {
    console.error(`[World] /api/world/news error: ${err.message}`);
    res.status(500).json({ ok: false, error: err.message, updatedAt: new Date().toISOString() });
  }
});

/* GET /api/world/sources — returns the persisted NEWS_SOURCES (id/name/url/category/enabled)
   so the Settings toggle list can render the real server-side state. */
app.get('/api/world/sources', (req, res) => {
  try {
    const { NEWS_SOURCES } = loadWorldSources();
    res.json({
      ok: true,
      sources: (NEWS_SOURCES || []).map((s) => ({
        id: s.id, name: s.name, url: s.url, category: s.category, enabled: s.enabled !== false,
      })),
      updatedAt: new Date().toISOString(),
    });
  } catch (err) {
    console.error(`[World] /api/world/sources error: ${err.message}`);
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/world/streams', async (req, res) => {
  try {
    // ?enabled=1 → return only enabled slots (dashboard puck rows use this).
    res.json(await worldGetStreams(req.query.slot, { enabledOnly: req.query.enabled === '1' }));
  } catch (err) {
    console.error(`[World] /api/world/streams error: ${err.message}`);
    res.status(500).json({ ok: false, error: err.message, updatedAt: new Date().toISOString() });
  }
});

/* POST /api/world/streams — {name, url | youtubeId, kind:'news'|'webcam'}.
   Validates a YouTube id (bare 11-char, watch/embed/live/shorts/youtu.be URL),
   sanitises the name, persists a new slot into world-sources.json STREAMS
   with id 'custom-<n>', and returns 200 {ok, slot}. Also accepts an HLS
   manifest URL (https, .m3u8) — stored as {slot,label,kind,url,sourceType:'hls'}. */
function worldValidateHlsUrl(input) {
  const v = String(input || '').trim();
  if (!v) return null;
  if (!/^https:\/\//i.test(v)) return null; // reject http:, javascript:, data:, etc.
  let u;
  try { u = new URL(v); } catch { return null; }
  if (u.protocol !== 'https:') return null;
  if (!u.hostname) return null;
  if (!/\.m3u8/i.test(u.pathname + u.search)) return null; // path or query must contain .m3u8
  return v;
}

function worldValidateYouTubeId(input) {
  const v = String(input || '').trim();
  if (!v) return null;
  if (/^[A-Za-z0-9_-]{11}$/.test(v)) return v; // bare 11-char id
  let u;
  try { u = new URL(v); } catch { return null; }
  if (!/^https?:$/.test(u.protocol)) return null;
  const host = u.hostname.replace(/^www\./i, '').toLowerCase();
  if (host !== 'youtube.com' && host !== 'youtu.be' && host !== 'm.youtube.com' && host !== 'music.youtube.com') return null;
  let id = null;
  if (host === 'youtu.be') {
    id = u.pathname.slice(1).split('/')[0];
  } else if (u.pathname === '/watch') {
    id = u.searchParams.get('v');
  } else if (u.pathname.startsWith('/embed/') || u.pathname.startsWith('/live/')) {
    id = u.pathname.split('/')[2];
  } else if (u.pathname.startsWith('/shorts/')) {
    id = u.pathname.split('/')[2];
  }
  if (!id) return null;
  id = String(id).trim();
  return /^[A-Za-z0-9_-]{11}$/.test(id) ? id : null;
}

function worldSanitizeName(name) {
  // Strip control chars, collapse whitespace, cap length; escape angle brackets.
  return String(name || '')
    .replace(/[\u0000-\u001F\u007F]/g, '')
    .replace(/[<>]/g, '')
    .replace(/\s+/g, ' ')
    .trim()
    .slice(0, 60);
}

app.post('/api/world/streams', (req, res) => {
  try {
    const body = req.body || {};
    const kind = body.kind === 'webcam' ? 'webcam' : (body.kind === 'news' ? 'news' : null);
    if (!kind) return res.status(400).json({ ok: false, error: "kind must be 'news' or 'webcam'" });
    const name = worldSanitizeName(body.name);
    if (!name) return res.status(400).json({ ok: false, error: 'name is required (max 60 chars)' });

    // HLS manifest URL path (https + .m3u8). Checked first; the YouTube path
    // below is unchanged for everything else.
    const hlsUrl = worldValidateHlsUrl(body.url || body.hlsUrl);
    if (hlsUrl) {
      const data = JSON.parse(fs.readFileSync(WORLD_SOURCES_PATH, 'utf-8'));
      const streams = Array.isArray(data.STREAMS) ? data.STREAMS : [];
      const dup = streams.find((s) =>
        (String(s.url || '').toLowerCase() === hlsUrl.toLowerCase()) ||
        String(s.label || '').toLowerCase() === name.toLowerCase());
      if (dup) return res.status(409).json({ ok: false, error: `duplicate stream: ${dup.slot} already uses this url or name` });
      let n = 1;
      const used = new Set(streams.map((s) => String(s.slot)));
      while (used.has(`custom-${n}`)) n++;
      const slot = `custom-${n}`;
      const entry = { slot, label: name, kind, url: hlsUrl, sourceType: 'hls', enabled: true };
      if (kind === 'webcam') entry.city = name.replace(/\s*webcam\s*$/i, '').trim() || null;
      else entry.city = null;
      streams.push(entry);
      data.STREAMS = streams;
      if (!saveWorldSources(data)) {
        return res.status(500).json({ ok: false, error: 'Failed to persist world-sources.json' });
      }
      console.log(`[World] stream added: ${slot} "${name}" (${kind}) hls=${hlsUrl}`);
      WORLD_CACHE.delete(`stream:${slot}`);
      return res.json({ ok: true, slot });
    }

    const youtubeId = worldValidateYouTubeId(body.youtubeId || body.url);
    if (!youtubeId) return res.status(400).json({ ok: false, error: 'invalid YouTube id or URL (expected 11-char id or watch/embed/live/shorts/youtu.be URL, or an https .m3u8 HLS manifest URL)' });

    const data = JSON.parse(fs.readFileSync(WORLD_SOURCES_PATH, 'utf-8'));
    const streams = Array.isArray(data.STREAMS) ? data.STREAMS : [];
    // Duplicate check: same id or same (case-insensitive) label already present.
    const dup = streams.find((s) =>
      s.youtubeId === youtubeId ||
      String(s.label || '').toLowerCase() === name.toLowerCase());
    if (dup) return res.status(409).json({ ok: false, error: `duplicate stream: ${dup.slot} already uses this id or name` });

    // Assign slot id 'custom-<n>' — lowest unused positive integer.
    let n = 1;
    const used = new Set(streams.map((s) => String(s.slot)));
    while (used.has(`custom-${n}`)) n++;
    const slot = `custom-${n}`;

    const entry = { slot, label: name, kind, channelId: null, enabled: true };
    if (kind === 'webcam') entry.city = name.replace(/\s*webcam\s*$/i, '').trim() || null;
    else entry.city = null;
    entry.youtubeId = youtubeId;
    streams.push(entry);
    data.STREAMS = streams;

    if (!saveWorldSources(data)) {
      return res.status(500).json({ ok: false, error: 'Failed to persist world-sources.json' });
    }
    console.log(`[World] stream added: ${slot} "${name}" (${kind}) id=${youtubeId}`);
    res.json({ ok: true, slot });
  } catch (err) {
    console.error(`[World] POST /api/world/streams error: ${err.message}`);
    res.status(500).json({ ok: false, error: err.message });
  }
});

/* POST /api/world/streams/toggle — {slot, enabled} flips a stream slot's
   enabled flag in world-sources.json, invalidates its probe cache, and
   returns 200 {ok, slot, enabled}. Built-in and custom slots alike. */
app.post('/api/world/streams/toggle', (req, res) => {
  try {
    const { slot, enabled } = req.body || {};
    if (!slot || typeof slot !== 'string') {
      return res.status(400).json({ ok: false, error: 'slot is required' });
    }
    if (typeof enabled !== 'boolean') {
      return res.status(400).json({ ok: false, error: 'enabled must be a boolean' });
    }
    const data = JSON.parse(fs.readFileSync(WORLD_SOURCES_PATH, 'utf-8'));
    const streams = Array.isArray(data.STREAMS) ? data.STREAMS : [];
    const entry = streams.find((s) => s.slot === slot);
    if (!entry) return res.status(404).json({ ok: false, error: `unknown slot: ${slot}` });
    entry.enabled = enabled;
    if (!saveWorldSources(data)) {
      return res.status(500).json({ ok: false, error: 'Failed to persist world-sources.json' });
    }
    // Invalidate the cached probe rows for this slot so the toggle takes effect immediately.
    WORLD_CACHE.delete(`stream:${slot}`);
    console.log(`[World] stream ${slot} ${enabled ? 'enabled' : 'disabled'}`);
    res.json({ ok: true, slot, enabled });
  } catch (err) {
    console.error(`[World] /api/world/streams/toggle error: ${err.message}`);
    res.status(500).json({ ok: false, error: err.message });
  }
});

/* DELETE /api/world/streams/:slot — remove a CUSTOM slot (custom-*) only.
   Built-in slots can be disabled (POST toggle) but never deleted: 403. */
app.delete('/api/world/streams/:slot', (req, res) => {
  try {
    const slot = String(req.params.slot || '');
    if (!/^custom-\d+$/.test(slot)) {
      return res.status(403).json({ ok: false, error: `built-in slot cannot be deleted: ${slot} (disable it instead)` });
    }
    const data = JSON.parse(fs.readFileSync(WORLD_SOURCES_PATH, 'utf-8'));
    const streams = Array.isArray(data.STREAMS) ? data.STREAMS : [];
    const idx = streams.findIndex((s) => s.slot === slot);
    if (idx === -1) return res.status(404).json({ ok: false, error: `unknown slot: ${slot}` });
    streams.splice(idx, 1);
    data.STREAMS = streams;
    if (!saveWorldSources(data)) {
      return res.status(500).json({ ok: false, error: 'Failed to persist world-sources.json' });
    }
    WORLD_CACHE.delete(`stream:${slot}`);
    console.log(`[World] stream deleted: ${slot}`);
    res.json({ ok: true, slot });
  } catch (err) {
    console.error(`[World] DELETE /api/world/streams/:slot error: ${err.message}`);
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/world/brief', async (req, res) => {
  try {
    const topN = Math.min(parseInt(req.query.limit, 10) || 15, 60);
    const [news, streams] = await Promise.all([
      worldGetNews({ all: '1', limit: topN }).catch((e) => ({ ok: false, error: e.message, items: [] })),
      worldGetStreams().catch((e) => ({ ok: false, error: e.message, streams: [] })),
    ]);
    res.json({
      ok: true,
      headlines: dedupeByTitle(news.items || []).slice(0, topN),
      streams,
      updatedAt: new Date().toISOString(),
    });
  } catch (err) {
    console.error(`[World] /api/world/brief error: ${err.message}`);
    res.status(500).json({ ok: false, error: err.message, updatedAt: new Date().toISOString() });
  }
});

/* POST /api/world/sources — {id, enabled} flips a news source and persists it.
   This is what the Settings toggle calls, so /api/world/news reflects it. */
app.post('/api/world/sources', (req, res) => {
  try {
    const { id, enabled } = req.body || {};
    if (!id || typeof id !== 'string') {
      return res.status(400).json({ ok: false, error: 'id is required' });
    }
    if (typeof enabled !== 'boolean') {
      return res.status(400).json({ ok: false, error: 'enabled must be a boolean' });
    }
    const data = JSON.parse(fs.readFileSync(WORLD_SOURCES_PATH, 'utf-8'));
    const src = (Array.isArray(data.NEWS_SOURCES) ? data.NEWS_SOURCES : []).find((s) => s.id === id);
    if (!src) return res.status(404).json({ ok: false, error: `unknown source: ${id}` });
    src.enabled = enabled;
    if (!saveWorldSources(data)) {
      return res.status(500).json({ ok: false, error: 'Failed to persist world-sources.json' });
    }
    // Invalidate the cached rows for this source so the toggle takes effect immediately.
    WORLD_CACHE.delete(`news:${id}`);
    res.json({ ok: true, id, enabled });
  } catch (err) {
    console.error(`[World] /api/world/sources error: ${err.message}`);
    res.status(500).json({ ok: false, error: err.message });
  }
});

/* ────────────────────────────────────────────────────────────
   SERVER STARTUP
   ──────────────────────────────────────────────────────────── */
const relayStartTime = new Date().toISOString();
const server = http.createServer(app);

// Log HTTP upgrade attempts for WebSocket debugging
server.on('upgrade', (req, socket, head) => {
  console.log(`[WS-Upgrade] ${req.method} ${req.url} from ${req.socket.remoteAddress}`);
});

// WS auth: browser WebSockets cannot send headers, so /ws upgrades may carry
// ?token=<token> on the URL or the relay_token cookie. Unauthenticated upgrades are
// REJECTED when RELAY_AUTH_TOKEN is set.
const wss = new WebSocketServer({
  server,
  path: '/ws',
  verifyClient: (info, cb) => {
    const check = verifyWsUpgrade(info.req);
    if (!check.ok) {
      console.warn(`[WS-Upgrade] REJECTED ${info.req.url} from ${info.req.socket.remoteAddress}: ${check.reason}`);
      cb(false, 401, 'Unauthorized');
      return;
    }
    cb(true);
  },
});

wss.on('connection', (ws, req) => {
  browserClients.add(ws);
  console.log(`[Browser] Client connected from ${req.socket.remoteAddress} (total: ${browserClients.size})`);

  // Send current state immediately
  try {
    ws.send(JSON.stringify({ type: 'GW_STATUS', data: getGwStatus() }));
    ws.send(JSON.stringify({ type: 'GW_STATE', data: getFullState() }));

    // Send recent events
    const recent = STATE.events.slice(-50);
    if (recent.length) {
      ws.send(JSON.stringify({ type: 'GW_EVENTS_BATCH', data: recent }));
    }
    console.log(`[Browser] Sent initial state (GW_STATUS + GW_STATE + ${recent.length} events)`);
  } catch (e) {
    console.error(`[Browser] Error sending initial state:`, e.message);
  }

  ws.on('close', (code, reason) => {
    browserClients.delete(ws);
    console.log(`[Browser] Client disconnected code=${code} (total: ${browserClients.size})`);
  });

  ws.on('error', (err) => {
    console.error(`[Browser] WS error:`, err.message);
  });
});

server.listen(CFG.RELAY_PORT, CFG.RELAY_BIND, () => {
  const addr = server.address();
  const listenAddr = addr ? `${addr.address}:${addr.port}` : `${CFG.RELAY_BIND}:${CFG.RELAY_PORT}`;
  console.log(`✅ Relay v2026.03.04b listening on http://${CFG.RELAY_BIND}:${CFG.RELAY_PORT}`);
  console.log(`   Chat method: chat.send RPC (NOT /v1/chat/completions HTTP)`);
  console.log(`   Browser WS:  ws://${CFG.RELAY_BIND}:${CFG.RELAY_PORT}/ws`);
  console.log(`   Intel feed:  ${INTEL_FEED_PATH}`);
  console.log(`   Dashboard:   http://localhost:${CFG.RELAY_PORT}/`);
  console.log(`   Team status: http://${CFG.RELAY_BIND}:${CFG.RELAY_PORT}/api/team-status`);
  console.log(`   Bound to ${CFG.RELAY_BIND} (set RELAY_BIND=0.0.0.0 to expose on the LAN)\n`);

  // Start gateway connection
  gwConnect();

  // Start post scheduler (default OFF; enable with SCHEDULER_ENABLED=1)
  const SCHEDULERS_ENABLED = process.env.SCHEDULER_ENABLED === '1';
  if (SCHEDULERS_ENABLED) {
    const { startScheduler, setBroadcast } = require('./post-scheduler');
    setBroadcast(broadcastToBrowsers);
    startScheduler();
  } else {
    console.log('[Scheduler] disabled (set SCHEDULER_ENABLED=1 to enable)');
  }

  // Start prompt scheduler (same guard)
  if (SCHEDULERS_ENABLED) {
    const { startPromptScheduler, setSendPrompt, setBroadcast: setPromptBroadcast } = require('./prompt-scheduler');
    setSendPrompt(async (agentId, message) => {
      if (!STATE.connected) throw new Error('Gateway not connected');
      const sk = `agent:${agentId}:main`;
      const idempotencyKey = `sched-${Date.now()}-${Math.random().toString(36).slice(2,8)}`;
      await gwRpc('chat.send', { sessionKey: sk, message, idempotencyKey });
    });
    setPromptBroadcast(broadcastToBrowsers);
    startPromptScheduler();
  } else {
    console.log('[PromptScheduler] disabled (set SCHEDULER_ENABLED=1 to enable)');
  }
});
