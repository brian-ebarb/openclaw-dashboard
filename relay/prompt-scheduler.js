'use strict';
/**
 * prompt-scheduler.js
 * Runs a node-cron job every minute, finds scheduled prompts that are due,
 * and fires them to the specified agent via the injected sendPrompt function.
 */

const cron = require('node-cron');
const fs   = require('fs');
const path = require('path');

const SCHEDULED_PROMPTS_PATH = process.env.SCHEDULED_PROMPTS_PATH
  || path.join(__dirname, 'scheduled-prompts.json');

// Injected by server.js
let _sendPrompt = null;
let _broadcast  = null;
function setSendPrompt(fn) { _sendPrompt = fn; }
function setBroadcast(fn)  { _broadcast  = fn; }

function readScheduledPrompts() {
  try {
    if (!fs.existsSync(SCHEDULED_PROMPTS_PATH)) return [];
    return JSON.parse(fs.readFileSync(SCHEDULED_PROMPTS_PATH, 'utf-8')) || [];
  } catch (e) {
    console.error('[PromptScheduler] Read error:', e.message);
    return [];
  }
}

function writeScheduledPrompts(prompts) {
  try {
    fs.writeFileSync(SCHEDULED_PROMPTS_PATH, JSON.stringify(prompts, null, 2), 'utf-8');
    return true;
  } catch (e) {
    console.error('[PromptScheduler] Write error:', e.message);
    return false;
  }
}

async function checkDuePrompts() {
  if (!_sendPrompt) return;
  const prompts = readScheduledPrompts();
  const now     = new Date();
  const dow     = now.getDay(); // 0=Sun … 6=Sat
  const hhmm    = `${String(now.getHours()).padStart(2,'0')}:${String(now.getMinutes()).padStart(2,'0')}`;
  // Current minute key — used to prevent double-fire within the same minute
  const minuteKey = now.toISOString().slice(0, 16); // "YYYY-MM-DDTHH:mm"

  let dirty = false;

  for (const sp of prompts) {
    if (!sp.enabled) continue;

    let isDue = false;

    if (sp.schedule.type === 'once') {
      const fireAt = sp.schedule.datetime ? new Date(sp.schedule.datetime) : null;
      if (fireAt && fireAt <= now && sp.lastRun !== minuteKey) {
        isDue = true;
        // Disable after firing so it doesn't repeat
        sp.enabled = false;
      }
    } else if (sp.schedule.type === 'recurring') {
      const days = Array.isArray(sp.schedule.days) ? sp.schedule.days : [];
      if (days.includes(dow) && sp.schedule.time === hhmm && sp.lastRun !== minuteKey) {
        isDue = true;
      }
    }

    if (!isDue) continue;

    try {
      await _sendPrompt(sp.agentId, sp.prompt);
      sp.lastRun    = minuteKey;
      sp.lastStatus = 'sent';
      sp.lastRunAt  = now.toISOString();
      console.log(`[PromptScheduler] Fired "${sp.name}" → agent ${sp.agentId}`);
    } catch (e) {
      sp.lastRun    = minuteKey; // still mark so we don't spam on error
      sp.lastStatus = 'failed: ' + e.message;
      console.error(`[PromptScheduler] Failed "${sp.name}":`, e.message);
    }

    dirty = true;
    if (_broadcast) {
      _broadcast({ type: 'SCHEDULED_PROMPT_FIRED', data: sp });
      if (sp.lastStatus === 'sent') {
        const taskTitle = `[SCHEDULED] ${sp.name || sp.prompt.slice(0, 80)}`;
        _broadcast({ type: 'TASK_CREATED', data: { agentId: sp.agentId, title: taskTitle } });
      }
    }
  }

  if (dirty) writeScheduledPrompts(prompts);
}

function startPromptScheduler() {
  cron.schedule('* * * * *', () => {
    checkDuePrompts().catch(e => console.error('[PromptScheduler] Unexpected error:', e.message));
  });
  console.log('[PromptScheduler] Started — checking for due prompts every minute');
}

module.exports = {
  startPromptScheduler, setSendPrompt, setBroadcast,
  readScheduledPrompts, writeScheduledPrompts, SCHEDULED_PROMPTS_PATH,
};
