'use strict';
/**
 * post-scheduler.js
 * Runs a node-cron job every minute, finds confirmed posts whose scheduledFor
 * time has passed, and delivers them via the appropriate platform module.
 */
require('dotenv').config({ path: require('path').join(__dirname, '.env') });

const cron      = require('node-cron');
const fs        = require('fs');
const path      = require('path');

const { postToFacebook }  = require('./post-facebook');
const { postToInstagram } = require('./post-instagram');
const { postToWordpress } = require('./post-wordpress');

const CONFIRMED_POSTS_PATH = process.env.CONFIRMED_POSTS_PATH
  || path.join(__dirname, 'confirmed-posts.json');

// Missed-post policy: posts this far past scheduledFor are NOT posted — they get status 'missed'.
const POST_LATE_GRACE_MIN = parseInt(process.env.POST_LATE_GRACE_MIN || '30', 10);
// A post stuck in 'posting' longer than this (relay died mid-post) is recovered as 'missed'.
const POSTING_STUCK_MIN = parseInt(process.env.POSTING_STUCK_MIN || '10', 10);

function readConfirmedPosts() {
  try {
    if (!fs.existsSync(CONFIRMED_POSTS_PATH)) return [];
    return JSON.parse(fs.readFileSync(CONFIRMED_POSTS_PATH, 'utf-8')) || [];
  } catch (e) {
    console.error('[Scheduler] Read error:', e.message);
    return [];
  }
}

function writeConfirmedPosts(posts) {
  try {
    fs.writeFileSync(CONFIRMED_POSTS_PATH, JSON.stringify(posts, null, 2), 'utf-8');
    return true;
  } catch (e) {
    console.error('[Scheduler] Write error:', e.message);
    return false;
  }
}

// broadcastToBrowsers is injected by server.js after require
let _broadcast = null;
function setBroadcast(fn) { _broadcast = fn; }

// Recover entries stuck in 'posting' (relay died mid-post) — mark them 'missed' and broadcast.
function recoverStuckPosting(posts, now) {
  let changed = false;
  for (const p of posts) {
    if (p.status !== 'posting') continue;
    const anchor = p.updatedAt || p.scheduledFor || p.createdAt;
    const anchorMs = anchor ? new Date(anchor).getTime() : NaN;
    // No usable timestamp: treat as stuck only on the very first pass after boot
    // (startScheduler runs it immediately), otherwise leave alone to avoid false positives.
    const ageMs = now.getTime() - anchorMs;
    if (!isFinite(ageMs)) continue;
    if (ageMs > POSTING_STUCK_MIN * 60 * 1000) {
      p.status       = 'missed';
      p.errorMessage = 'interrupted while posting — verify whether it went out before retrying';
      changed = true;
      console.warn(`[Scheduler] Recovered stuck 'posting' post ${p.id} (${p.platform}) → missed`);
      if (_broadcast) _broadcast({ type: 'CONFIRMED_POST_UPDATED', data: { ...p } });
    }
  }
  if (changed) writeConfirmedPosts(posts);
  return changed;
}

async function checkDuePosts() {
  const posts = readConfirmedPosts();
  const now   = new Date();

  // Cheap stuck-'posting' recovery on every tick
  recoverStuckPosting(posts, now);

  const due = posts.filter(
    p => p.status === 'confirmed' && p.scheduledFor && new Date(p.scheduledFor) <= now
  );
  if (due.length === 0) return;

  // Missed-post policy: anything more than POST_LATE_GRACE_MIN past scheduledFor
  // is not posted — it becomes 'missed' so the user can decide (post now / reschedule).
  const graceMs = POST_LATE_GRACE_MIN * 60 * 1000;
  const toPost  = [];
  let missedAny = false;
  for (const p of due) {
    const lateMs = now.getTime() - new Date(p.scheduledFor).getTime();
    if (lateMs > graceMs) {
      const lateH = Math.round(lateMs / 3600000);
      p.status       = 'missed';
      p.errorMessage = `missed scheduled time by ${lateH} h — not posted`;
      missedAny = true;
      console.warn(`[Scheduler] Missed post ${p.id} (${p.platform}) — ${lateH} h past schedule, not posted`);
      if (_broadcast) _broadcast({ type: 'CONFIRMED_POST_UPDATED', data: { ...p } });
    } else {
      toPost.push(p);
    }
  }
  // Mark as 'posting' immediately to prevent double-fire
  for (const p of toPost) p.status = 'posting';
  if (missedAny || toPost.length > 0) writeConfirmedPosts(posts);

  for (const post of toPost) {
    try {
      let result;
      if (post.platform === 'facebook')  result = await postToFacebook(post);
      else if (post.platform === 'instagram') result = await postToInstagram(post);
      else if (post.platform === 'blog') result = await postToWordpress(post);
      else throw new Error(`Unknown platform: ${post.platform}`);

      post.status         = 'posted';
      post.postedAt       = new Date().toISOString();
      post.externalPostId = result.postId || null;
      console.log(`[Scheduler] Posted ${post.platform} post ${post.id} → ${result.postId}`);
    } catch (e) {
      post.status       = 'failed';
      post.errorMessage = e.message;
      console.error(`[Scheduler] Failed to post ${post.platform} post ${post.id}:`, e.message);
    }

    // Save after each attempt so partial success is preserved
    const all = readConfirmedPosts();
    const idx = all.findIndex(p => p.id === post.id);
    if (idx !== -1) all[idx] = post;
    writeConfirmedPosts(all);

    if (_broadcast) {
      _broadcast({ type: 'CONFIRMED_POST_UPDATED', data: post });
    }
  }
}

function startScheduler() {
  // On boot: recover any posts left stuck in 'posting' by a previous crash/restart.
  try { recoverStuckPosting(readConfirmedPosts(), new Date()); } catch (e) { console.error('[Scheduler] Boot recovery error:', e.message); }
  cron.schedule('* * * * *', () => {
    checkDuePosts().catch(e => console.error('[Scheduler] Unexpected error:', e.message));
  });
  console.log('[Scheduler] Started — checking for due posts every minute');
}

module.exports = { startScheduler, setBroadcast, readConfirmedPosts, writeConfirmedPosts, CONFIRMED_POSTS_PATH };
