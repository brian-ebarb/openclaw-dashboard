'use strict';
/**
 * post-instagram.js
 * Posts to an Instagram Business Account via Meta Graph API (two-step).
 */
require('dotenv').config({ path: require('path').join(__dirname, '.env') });

const IG_BUSINESS_ACCOUNT_ID = process.env.IG_BUSINESS_ACCOUNT_ID;
const FB_PAGE_ACCESS_TOKEN   = process.env.FB_PAGE_ACCESS_TOKEN;
const GRAPH_BASE             = 'https://graph.facebook.com/v22.0';

async function postToInstagram(post) {
  const { default: fetch } = await import('node-fetch');

  if (!IG_BUSINESS_ACCOUNT_ID || !FB_PAGE_ACCESS_TOKEN) {
    throw new Error('IG_BUSINESS_ACCOUNT_ID and FB_PAGE_ACCESS_TOKEN must be set in .env');
  }

  const caption = [post.content, post.hashtags].filter(Boolean).join('\n\n');

  // Step 1: Create media container
  const containerBody = {
    caption,
    access_token: FB_PAGE_ACCESS_TOKEN,
  };
  if (post.imageUrl) {
    containerBody.image_url  = post.imageUrl;
    containerBody.media_type = 'IMAGE';
  }

  const containerRes = await fetch(`${GRAPH_BASE}/${IG_BUSINESS_ACCOUNT_ID}/media`, {
    method:  'POST',
    headers: { 'Content-Type': 'application/json' },
    body:    JSON.stringify(containerBody),
  });
  const containerData = await containerRes.json();
  if (!containerRes.ok || containerData.error) {
    throw new Error(containerData.error?.message || `IG media container error: ${containerRes.status}`);
  }
  const creationId = containerData.id;

  // Step 2: Poll until container status = FINISHED (required before publishing)
  let ready = false;
  for (let attempt = 0; attempt < 15; attempt++) {
    await new Promise(r => setTimeout(r, 3000)); // wait 3 s between polls
    const statusRes  = await fetch(`${GRAPH_BASE}/${creationId}?fields=status_code&access_token=${FB_PAGE_ACCESS_TOKEN}`);
    const statusData = await statusRes.json();
    if (statusData.status_code === 'FINISHED') { ready = true; break; }
    if (statusData.status_code === 'ERROR') {
      throw new Error(`IG container processing failed: ${JSON.stringify(statusData)}`);
    }
  }
  if (!ready) throw new Error('IG container did not finish processing within timeout');

  // Step 3: Publish the container
  const publishRes = await fetch(`${GRAPH_BASE}/${IG_BUSINESS_ACCOUNT_ID}/media_publish`, {
    method:  'POST',
    headers: { 'Content-Type': 'application/json' },
    body:    JSON.stringify({ creation_id: creationId, access_token: FB_PAGE_ACCESS_TOKEN }),
  });
  const publishData = await publishRes.json();
  if (!publishRes.ok || publishData.error) {
    throw new Error(publishData.error?.message || `IG publish error: ${publishRes.status}`);
  }
  const postId = publishData.id;

  // Step 3: Post first comment if provided
  if (post.firstComment) {
    try {
      await fetch(`${GRAPH_BASE}/${postId}/comments`, {
        method:  'POST',
        headers: { 'Content-Type': 'application/json' },
        body:    JSON.stringify({ message: post.firstComment, access_token: FB_PAGE_ACCESS_TOKEN }),
      });
    } catch (e) {
      console.warn('[IG] First comment failed (post still published):', e.message);
    }
  }

  return { ok: true, postId };
}

module.exports = { postToInstagram };
