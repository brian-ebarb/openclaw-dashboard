'use strict';
/**
 * post-facebook.js
 * Posts to a Facebook Page via Meta Graph API.
 */
require('dotenv').config({ path: require('path').join(__dirname, '.env') });

const FB_PAGE_ID          = process.env.FB_PAGE_ID;
const FB_PAGE_ACCESS_TOKEN = process.env.FB_PAGE_ACCESS_TOKEN;
const GRAPH_BASE          = 'https://graph.facebook.com/v22.0';

async function postToFacebook(post) {
  // Lazy-load node-fetch (ESM package, use dynamic import)
  const { default: fetch } = await import('node-fetch');

  if (!FB_PAGE_ID || !FB_PAGE_ACCESS_TOKEN) {
    throw new Error('FB_PAGE_ID and FB_PAGE_ACCESS_TOKEN must be set in .env');
  }

  const message = [post.content, post.hashtags].filter(Boolean).join('\n\n');

  let url, body;
  if (post.imageUrl) {
    // Post photo with caption
    url = `${GRAPH_BASE}/${FB_PAGE_ID}/photos`;
    body = {
      url:          post.imageUrl,
      caption:      message,
      access_token: FB_PAGE_ACCESS_TOKEN,
    };
  } else {
    // Plain text post
    url = `${GRAPH_BASE}/${FB_PAGE_ID}/feed`;
    body = {
      message:      message,
      access_token: FB_PAGE_ACCESS_TOKEN,
    };
  }

  const res = await fetch(url, {
    method:  'POST',
    headers: { 'Content-Type': 'application/json' },
    body:    JSON.stringify(body),
  });

  const data = await res.json();
  if (!res.ok || data.error) {
    throw new Error(data.error?.message || `Facebook API error: ${res.status}`);
  }

  return { ok: true, postId: data.id || data.post_id };
}

module.exports = { postToFacebook };
