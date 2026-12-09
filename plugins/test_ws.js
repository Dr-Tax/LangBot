'use strict';

const WebSocket = require('ws');
const { once } = require('node:events');
const { setTimeout: sleep } = require('node:timers/promises');

// ---- Config (overridable via environment) ----
const HOST = process.env.LANGBOT_HOST ?? 'langbot-test.rockchin.top';
const PIPELINE_ID =
  process.env.LANGBOT_PIPELINE_ID ?? '48963ec3-5f45-4078-a81e-ce0c569566fd';
const WS_URL = `wss://${HOST}/api/v1/pipelines/${PIPELINE_ID}/ws/connect?session_type=group`;

const CONNECT_TIMEOUT_MS = 10_000;
const SEND_INTERVAL_MS = 1_000;
const SETTLE_DELAY_MS = 3_000;
const REPLY_TIMEOUT_MS = 30_000;
const LOG_LIMIT = 800;

const GROUP_MESSAGES = [
  '大家好，今天的会议几点开始？',
  '下午3点，讨论新版本的发布计划',
  '好的，我准备了性能测试报告',
  'Bob那边CI/CD流程改好了吗',
  '改好了，现在自动部署到staging了',
  '我觉得我们应该先修复那个内存泄漏的问题',
  '同意，内存泄漏在高并发下会导致OOM',
  '那就优先级调高，这个版本必须修',
  '我来负责修这个，预计需要两天',
  '我可以帮忙review代码',
];

// ---- Helpers ----
const parseMessage = (data) => {
  try {
    return JSON.parse(data.toString());
  } catch {
    return null;
  }
};

const buildTextMessage = (text) => ({
  type: 'message',
  message: [{ type: 'Plain', text }],
});

function send(ws, text) {
  if (ws.readyState !== WebSocket.OPEN) {
    throw new Error('Cannot send: WebSocket is not open');
  }
  ws.send(JSON.stringify(buildTextMessage(text)));
  console.log(`[SENT] ${text}`);
}

/**
 * Resolves with the first message matching `predicate`,
 * or `null` if `timeoutMs` passes first.
 * Rejects if the socket closes while waiting.
 */
function waitForMessage(ws, predicate, timeoutMs) {
  return new Promise((resolve, reject) => {
    const cleanup = () => {
      clearTimeout(timer);
      ws.off('message', onMessage);
      ws.off('close', onClose);
    };
    const onMessage = (data) => {
      const msg = parseMessage(data);
      if (msg && predicate(msg)) {
        cleanup();
        resolve(msg);
      }
    };
    const onClose = () => {
      cleanup();
      reject(new Error('Connection closed while waiting for a message'));
    };
    const timer = setTimeout(() => {
      cleanup();
      resolve(null);
    }, timeoutMs);

    ws.on('message', onMessage);
    ws.on('close', onClose);
  });
}

const isConnected = (msg) => msg.type === 'connected';
// ASSUMPTION: any non-"connected" message counts as a bot reply.
// Tighten this if the server sends other event types.
const isBotReply = (msg) => msg.type !== 'connected';

async function sendAndAwaitReply(ws, text) {
  const reply = waitForMessage(ws, isBotReply, REPLY_TIMEOUT_MS);
  send(ws, text);
  const msg = await reply;
  console.log(msg ? '[OK] Reply received' : `[WARN] No reply within ${REPLY_TIMEOUT_MS / 1000}s`);
  return msg;
}

// ---- Main ----
async function main() {
  console.log(`Connecting to ${WS_URL}`);
  const ws = new WebSocket(WS_URL, {
    headers: { Origin: `https://${HOST}` },
    handshakeTimeout: CONNECT_TIMEOUT_MS,
  });

  ws.on('message', (data) => {
    const msg = parseMessage(data);
    const text = msg ? JSON.stringify(msg, null, 2) : data.toString();
    console.log('[RECV]', text.slice(0, LOG_LIMIT));
  });
  ws.on('close', (code, reason) => console.log(`Closed: ${code} ${reason}`));

  try {
    await once(ws, 'open'); // rejects automatically on 'error'
    console.log('Socket open, waiting for "connected"...');

    if (!(await waitForMessage(ws, isConnected, CONNECT_TIMEOUT_MS))) {
      throw new Error('Timed out waiting for "connected" message');
    }

    console.log(`\n--- Sending ${GROUP_MESSAGES.length} group messages ---`);
    for (const text of GROUP_MESSAGES) {
      send(ws, text);
      await sleep(SEND_INTERVAL_MS);
    }

    await sleep(SETTLE_DELAY_MS);

    console.log('\n--- Command summary ---');
    await sendAndAwaitReply(ws, '!summary');

    console.log('\n--- Natural-language summary ---');
    await sendAndAwaitReply(ws, '请帮我总结一下群聊内容');

    console.log('\nDone.');
  } finally {
    ws.close();
  }
}

main().catch((err) => {
  console.error('Error:', err.message);
  process.exitCode = 1;
});