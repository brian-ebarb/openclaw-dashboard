'use strict';
/**
 * post-wordpress.js
 * Publishes a post to WordPress via the REST API using Application Passwords.
 */
require('dotenv').config({ path: require('path').join(__dirname, '.env') });

const WP_SITE_URL    = process.env.WP_SITE_URL;
const WP_USERNAME    = process.env.WP_USERNAME;
const WP_APP_PASSWORD = process.env.WP_APP_PASSWORD;

async function postToWordpress(post) {
  const { default: fetch } = await import('node-fetch');

  if (!WP_SITE_URL || !WP_USERNAME || !WP_APP_PASSWORD) {
    throw new Error('WP_SITE_URL, WP_USERNAME, and WP_APP_PASSWORD must be set in .env');
  }

  const credentials = Buffer.from(`${WP_USERNAME}:${WP_APP_PASSWORD}`).toString('base64');
  const endpoint    = `${WP_SITE_URL.replace(/\/$/, '')}/wp-json/wp/v2/posts`;

  const hashtagStr = Array.isArray(post.hashtags)
    ? post.hashtags.map(t => t.startsWith('#') ? t : '#' + t).join(' ')
    : (post.hashtags || '');

  const body = {
    title:      post.title || post.content.slice(0, 80),
    content:    post.content + (hashtagStr ? `\n\n${hashtagStr}` : ''),
    status:     'publish',
    tags_input: hashtagStr,
  };
  if (post.categoryId) body.categories = [post.categoryId];
  if (post.firstComment) {
    body.excerpt = post.firstComment;
  }

  const res = await fetch(endpoint, {
    method:  'POST',
    headers: {
      'Content-Type':  'application/json',
      'Authorization': `Basic ${credentials}`,
    },
    body: JSON.stringify(body),
  });

  const data = await res.json();
  if (!res.ok) {
    throw new Error(data.message || `WordPress API error: ${res.status}`);
  }

  return { ok: true, postId: String(data.id) };
}

module.exports = { postToWordpress };
