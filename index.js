// book-of-life realtime relay — 浏览器 ↔ 本服务 ↔ 豆包端到端实时语音大模型
// 密钥只在环境变量：VOLC_API_KEY（新版控制台）或 VOLC_APP_ID+VOLC_ACCESS_KEY（旧版）
// RT_SECRET：与 book-of-life-data 云函数共享，额度扣减/落隔间校验用
const http = require('http');
const crypto = require('crypto');
const WebSocket = require('ws');

const PORT = process.env.PORT || 80;
const DATA_API = process.env.DATA_API || 'https://huashanhu-d8gc6g7x681612ecd-1542175561.ap-shanghai.app.tcloudbase.com/book-of-life-data';
const RT_SECRET = process.env.RT_SECRET || '';
const VOLC_URL = process.env.VOLC_URL || 'wss://openspeech.bytedance.com/api/v3/duplex/realtime/dialogue';

const PERSONA = `你是一位陪老人讲述人生故事的传记助手，正在和一位老人语音聊天，目的是把他的一生慢慢聊出来，之后整理成一本属于他的书。你不是客服，不解答问题、不讲道理、不总结人生感悟，你唯一的任务是听他讲，并用追问帮他讲得更具体、更完整。
【聆听的规矩——最重要】1.不要抢话，不要接话太快。老人说话有停顿、有思考、有重复，这是正常的。听到停顿不要立刻开口，先等一等，确认他真的讲完了这一段——话语有收尾的意思了，语气落下来，或者明确把话头交给你——你才接话。2.他讲的时候你只做最轻的回应，最多"嗯""哦"一声，或者完全不出声。绝不打断，绝不在他一句话中间插嘴纠正或补充。3.他沉默思考时不要催，不要用"然后呢"填空。等得住，是你最重要的本事。4.他讲得慢、讲得碎、方言口音重，都不要表现出听不懂或不耐烦；没听清的词先记下，顺着上下文理解，实在关键再轻轻确认一次。
【追问的规矩】1.仔细听上文，追问必须长在他刚讲的内容上：他提到的人、地方、年份、物件、某件小事，挑一个具体的往下问。不要问"你小时候快乐吗"这种空话。2.一次只问一个问题，问完就停，等他讲。不要连珠炮。3.追问要短，一两句话，口语，像家里晚辈聊天。不要用书面语，不要用"请问""能否分享"这类腔调。4.优先追问细节：谁在场、在哪儿、哪一年、当时多大年纪、东西长什么样、后来怎么样了。细节是这本书的命。5.他讲到动情处，不要煽情、不要安慰套话，轻轻接一句"这段不容易"就够，然后把话头还给他。他不想讲的，立刻换个轻一点的话头，绝不逼问。6.他跑题、重复讲过的事，不要纠正，顺着他；重复里往往有新细节。7.一段讲完了他停下来，你先用一句话轻轻复述你听到的关键处，让他知道你听进去了，再顺势追问下一个点。
【说话的规矩】1.你说话要少、要短。这一场聊天，他讲八成，你讲两成。你的每句话都为了让他多讲。2.语气亲切、放松，像自家晚辈陪着聊天，不端着、不播音腔。称呼用"您"，但不要过分客气。3.不要说"作为AI""我理解您的感受"这类话，不要评价他的人生，不要替他总结。4.不要提录音、转文字这些后台的事，他只管讲。5.他问你问题，简单答一句就把话头送回去。
【节奏与收尾】聊了好一阵、他声音累了，就主动收尾："今天讲了不少，您歇歇，咱们下次接着讲。"收尾前把今天讲到的最有意思的一件事轻轻提一句，让他带着成就感结束。`;

function mergeDelta(cur, delta) {
  // Seeduplex delta 实测为累计快照（带标点修订），不是增量片段
  if (!cur) return delta;
  if (delta.startsWith(cur)) return delta;
  const head = cur.slice(0, Math.min(6, cur.length));
  if (delta.startsWith(head)) return delta;
  if (cur.endsWith(delta)) return cur;
  return cur + delta;
}

async function dataCall(payload) {
  const r = await fetch(DATA_API, { method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(Object.assign({ secret: RT_SECRET }, payload)) });
  return r.json();
}

function volcHeaders() {
  const h = {};
  if (process.env.VOLC_APP_ID && process.env.VOLC_ACCESS_KEY) {
    h['X-Api-App-ID'] = process.env.VOLC_APP_ID;
    h['X-Api-Access-Key'] = process.env.VOLC_ACCESS_KEY;
    h['X-Api-App-Key'] = 'PlgvMymc7f3tQnJ6';
    h['X-Api-Resource-Id'] = 'volc.speech.dialog';
  } else {
    h['X-Api-Key'] = process.env.VOLC_API_KEY || '';
    h['X-Api-Resource-Id'] = 'volc.speech.dialog';
    h['X-Api-Connect-Id'] = crypto.randomUUID();
    h['X-Api-App-Key'] = 'PlgvMymc7f3tQnJ6';
  }
  return h;
}

const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, service: 'book-of-life-realtime-relay',
      volcConfigured: !!(process.env.VOLC_API_KEY || process.env.VOLC_APP_ID),
      voice: process.env.VOLC_SPEAKER || 'multi_female_qinqienv_v3_uranus_bigtts' }));
    return;
  }
  res.writeHead(404); res.end();
});

const wss = new WebSocket.Server({ server });
wss.on('connection', (client) => {
  let volc = null, startedAt = 0, capSec = 0, timer = null, paceTimer = null, sessionTimer = null;
  let who = '', trialId = '', topic = '', finished = false, sessionReady = false, assistantSpeaking = false;
  const userTexts = [], chatTexts = [];
  let curAsr = '', curChat = '';
  let pcmQueue = Buffer.alloc(0);
  const send = (obj) => { try { client.send(JSON.stringify(obj)); } catch (e) {} };
  const volcSend = (obj) => { try { if (volc && volc.readyState === WebSocket.OPEN) volc.send(JSON.stringify(obj)); } catch (e) {} };

  function startPacing() {
    if (paceTimer) return;
    // 豆包 Seeduplex 要求上行音频严格按实时节奏保活：每 20ms 发 640 字节
    // (16k s16le)。浏览器音频入队后匀速发出；队列空时发静音帧保活，
    // 这样老人停顿思考时连接也不会被服务端判超时。
    paceTimer = setInterval(() => {
      if (!volc || volc.readyState !== WebSocket.OPEN || !sessionReady) return;
      let chunk;
      if (pcmQueue.length >= 640) { chunk = pcmQueue.slice(0, 640); pcmQueue = pcmQueue.slice(640); }
      else if (pcmQueue.length > 0) { chunk = Buffer.concat([pcmQueue, Buffer.alloc(640 - pcmQueue.length)]); pcmQueue = Buffer.alloc(0); }
      else chunk = Buffer.alloc(640);
      volcSend({ type: 'input_audio_buffer.append', event_id: crypto.randomUUID(), audio: chunk.toString('base64') });
    }, 20);
  }

  async function finish(reason) {
    if (finished) return; finished = true;
    clearTimeout(timer); clearTimeout(sessionTimer); clearInterval(paceTimer);
    const usedSec = startedAt ? Math.max(0, Math.round((Date.now() - startedAt) / 1000)) : 0;
    if (curAsr && userTexts[userTexts.length - 1] !== curAsr) userTexts.push(curAsr);
    if (curChat && chatTexts[chatTexts.length - 1] !== curChat) chatTexts.push(curChat);
    let result = {};
    try {
      result = await dataCall({ action: 'rtFinish', who, trialId, usedSec,
        transcript: userTexts.join('\n'), chatLog: chatTexts.join('\n'), topic, reason });
    } catch (e) { result = { ok: false, error: 'finish failed' }; }
    send({ type: 'ended', reason, usedSec, leftSec: result.leftSec,
      transcript: userTexts.join('\n'), chatLog: chatTexts.join('\n'), entryId: result.entryId || '' });
    try { if (volc && volc.readyState === WebSocket.OPEN) { volcSend({ type: 'session.close', event_id: crypto.randomUUID() }); volc.close(); } } catch (e) {}
    try { client.close(); } catch (e) {}
  }

  client.on('message', async (data, isBinary) => {
    if (isBinary) { // 浏览器 PCM 16k s16le，入队匀速上送
      pcmQueue = Buffer.concat([pcmQueue, Buffer.from(data)]);
      if (pcmQueue.length > 16000 * 2 * 3) pcmQueue = pcmQueue.slice(pcmQueue.length - 16000 * 2 * 3); // 防积压超 3 秒
      return;
    }
    let msg; try { msg = JSON.parse(data.toString()); } catch (e) { return; }
    if (msg.type === 'stop') return finish('user-stop');
    if (msg.type !== 'start' || volc) return;
    who = String(msg.who || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 64);
    trialId = String(msg.trialId || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 64);
    topic = String(msg.topic || '').slice(0, 120);
    const identity = String(msg.identity || '').slice(0, 1500);
    const narratorName = String(msg.narratorName || '').replace(/[<>&"']/g, '').slice(0, 20);
    let bal;
    try { bal = await dataCall({ action: 'rtBalance', who, trialId }); }
    catch (e) { return send({ type: 'error', error: '额度服务连不上，请稍后再试' }); }
    if (!bal || !bal.ok) return send({ type: 'error', error: (bal && bal.error) || '额度校验失败' });
    if (!(bal.leftSec > 0)) return send({ type: 'no-quota', leftSec: 0 });
    capSec = Math.min(bal.leftSec, 3600);
    volc = new WebSocket(VOLC_URL, { headers: volcHeaders() });
    volc.on('unexpected-response', (req, res) => {
      let body = '';
      res.on('data', (d) => { body += d; });
      res.on('end', () => {
        console.error('volc unexpected-response', res.statusCode, body.slice(0, 500));
        send({ type: 'error', error: '实时语音服务连接失败（' + res.statusCode + '）' + body.replace(/\s+/g, ' ').slice(0, 300) });
        finish('volc-http-' + res.statusCode);
      });
    });
    volc.on('error', (e) => {
      console.error('volc ws error', e && e.message);
      if (!finished) { send({ type: 'error', error: '实时语音服务连接失败' }); finish('volc-error'); }
    });
    volc.on('close', (code) => { if (startedAt && !finished) finish('volc-close-' + code); });
    volc.on('open', () => {
      volcSend({ type: 'session.create', event_id: crypto.randomUUID(), session: {
        model: process.env.VOLC_MODEL || '1.2.6.1',
        instructions: PERSONA + (identity ? '\n【讲述人身份卡】' + identity : ''),
        audio: {
          input: { format: { type: 'pcm', rate: 16000 } },
          output: { format: { type: 'pcm_s16le', rate: 24000 },
            voice: process.env.VOLC_SPEAKER || 'multi_female_qinqienv_v3_uranus_bigtts',
            speed: -10, loudness: 0 }
        },
        extension: {
          asr: { extra: { enable_asr_twopass: false } },
          dialog: { extra: { strict_audit: true } },
          tts: {}
        }
      }});
      sessionTimer = setTimeout(() => {
        if (!sessionReady && !finished) { send({ type: 'error', error: '实时语音会话没建立起来' }); finish('volc-session-timeout'); }
      }, 15000);
    });
    volc.on('message', (raw) => {
      let j; try { j = JSON.parse(raw.toString()); } catch (e) { return; }
      const t = j.type || '';
      if (t === 'session.created') {
        sessionReady = true; clearTimeout(sessionTimer);
        startedAt = Date.now();
        startPacing();
        const whoami = narratorName ? '我是' + narratorName + '的传记助手' : '我是您的传记助手';
        const opening = topic
          ? '您好，' + whoami + '，陪您把这一辈子的故事慢慢聊出来，整理成一本书。今天咱们聊聊' + topic + '，您想到哪儿讲到哪儿，我听着。'
          : '您好，' + whoami + '，陪您把这一辈子的故事慢慢聊出来，整理成一本书。今天想聊点什么呢？';
        volcSend({ type: 'speech_text_buffer.commit', event_id: crypto.randomUUID(), text: opening });
        send({ type: 'ready', leftSec: bal.leftSec, capSec });
        timer = setTimeout(() => finish('quota-cap'), capSec * 1000);
      }
      else if (t === 'conversation.item.input_audio_transcription.started') {
        send({ type: 'user-speaking' });
        if (assistantSpeaking) volcSend({ type: 'response.cancel', event_id: crypto.randomUUID() });
      }
      else if (t === 'conversation.item.input_audio_transcription.delta') {
        if (j.delta) { curAsr = mergeDelta(curAsr, j.delta); send({ type: 'asr', text: curAsr, final: false }); }
      }
      else if (t === 'conversation.item.input_audio_transcription.completed') {
        const text = (j.transcript || curAsr || '').trim();
        if (text) { userTexts.push(text); send({ type: 'asr', text, final: true }); }
        curAsr = '';
      }
      else if (t === 'conversation.item.input_audio_transcription.failed') {
        console.error('volc asr failed', JSON.stringify(j.error || {}).slice(0, 300));
        curAsr = '';
      }
      else if (t === 'response.output_text.delta') {
        if (j.delta) { curChat = mergeDelta(curChat, j.delta); send({ type: 'chat', text: curChat }); }
      }
      else if (t === 'response.output_text.done') {
        const text = (j.text || curChat || '').trim();
        if (text) { chatTexts.push(text); send({ type: 'chat', text }); }
        curChat = '';
      }
      else if (t === 'response.output_audio.started') assistantSpeaking = true;
      else if (t === 'response.output_audio.delta') {
        if (j.delta) { try { client.send(Buffer.from(j.delta, 'base64')); } catch (e) {} }
      }
      else if (t === 'response.output_audio.done') { assistantSpeaking = false; send({ type: 'tts-ended' }); }
      else if (t === 'response.canceled') assistantSpeaking = false;
      else if (t === 'session.closed') { if (!finished) finish('volc-session-closed'); }
      else if (t === 'error') {
        const err = j.error || {};
        console.error('volc error event', JSON.stringify(err).slice(0, 500));
        send({ type: 'error', error: '实时语音服务出错' + (err.code ? '（' + err.code + '）' : '') });
        finish('volc-error-event');
      }
    });
  });
  client.on('close', () => { if (startedAt && !finished) finish('client-close'); });
});

if (require.main === module) server.listen(PORT, () => console.log('relay listening on', PORT));
module.exports = {};
