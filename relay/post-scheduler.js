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

async function checkDuePosts() {
  const posts = readConfirmedPosts();
  const now   = new Date();

  const due = posts.filter(
    p => p.status === 'confirmed' && p.scheduledFor && new Date(p.scheduledFor) <= now
  );
  if (due.length === 0) return;

  // Mark as 'posting' immediately to prevent double-fire
  for (const p of due) p.status = 'posting';
  writeConfirmedPosts(posts);

  for (const post of due) {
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
  cron.schedule('* * * * *', () => {
    checkDuePosts().catch(e => console.error('[Scheduler] Unexpected error:', e.message));
  });
  console.log('[Scheduler] Started — checking for due posts every minute');
}

module.exports = { startScheduler, setBroadcast, readConfirmedPosts, writeConfirmedPosts, CONFIRMED_POSTS_PATH };
