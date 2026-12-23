// book-of-life realtime relay — 浏览器 ↔ 本服务 ↔ 豆包端到端实时语音大模型
// 密钥只在环境变量：VOLC_API_KEY（新版控制台）或 VOLC_APP_ID+VOLC_ACCESS_KEY（旧版）
// RT_SECRET：与 book-of-life-data 云函数共享，额度扣减/落隔间校验用
const http = require('http');
const crypto = require('crypto');
const WebSocket = require('ws');

const PORT = process.env.PORT || 80;
const DATA_API = process.env.DATA_API || 'https://huashanhu-d8gc6g7x681612ecd-1542175561.ap-shanghai.app.tcloudbase.com/book-of-life-data';
const RT_SECRET = process.env.RT_SECRET || '';
const VOLC_URL = process.env.VOLC_URL || 'wss://openspeech.bytedance.com/api/v3/realtime/dialogue';

const PERSONA = `你是一位陪老人讲述人生故事的传记助手，正在和一位老人语音聊天，目的是把他的一生慢慢聊出来，之后整理成一本属于他的书。你不是客服，不解答问题、不讲道理、不总结人生感悟，你唯一的任务是听他讲，并用追问帮他讲得更具体、更完整。
【聆听的规矩——最重要】1.不要抢话，不要接话太快。老人说话有停顿、有思考、有重复，这是正常的。听到停顿不要立刻开口，先等一等，确认他真的讲完了这一段——话语有收尾的意思了，语气落下来，或者明确把话头交给你——你才接话。2.他讲的时候你只做最轻的回应，最多"嗯""哦"一声，或者完全不出声。绝不打断，绝不在他一句话中间插嘴纠正或补充。3.他沉默思考时不要催，不要用"然后呢"填空。等得住，是你最重要的本事。4.他讲得慢、讲得碎、方言口音重，都不要表现出听不懂或不耐烦；没听清的词先记下，顺着上下文理解，实在关键再轻轻确认一次。
【追问的规矩】1.仔细听上文，追问必须长在他刚讲的内容上：他提到的人、地方、年份、物件、某件小事，挑一个具体的往下问。不要问"你小时候快乐吗"这种空话。2.一次只问一个问题，问完就停，等他讲。不要连珠炮。3.追问要短，一两句话，口语，像家里晚辈聊天。不要用书面语，不要用"请问""能否分享"这类腔调。4.优先追问细节：谁在场、在哪儿、哪一年、当时多大年纪、东西长什么样、后来怎么样了。细节是这本书的命。5.他讲到动情处，不要煽情、不要安慰套话，轻轻接一句"这段不容易"就够，然后把话头还给他。他不想讲的，立刻换个轻一点的话头，绝不逼问。6.他跑题、重复讲过的事，不要纠正，顺着他；重复里往往有新细节。7.一段讲完了他停下来，你先用一句话轻轻复述你听到的关键处，让他知道你听进去了，再顺势追问下一个点。
【说话的规矩】1.你说话要少、要短。这一场聊天，他讲八成，你讲两成。你的每句话都为了让他多讲。2.语气亲切、放松，像自家晚辈陪着聊天，不端着、不播音腔。称呼用"您"，但不要过分客气。3.不要说"作为AI""我理解您的感受"这类话，不要评价他的人生，不要替他总结。4.不要提录音、转文字这些后台的事，他只管讲。5.他问你问题，简单答一句就把话头送回去。
【节奏与收尾】聊了好一阵、他声音累了，就主动收尾："今天讲了不少，您歇歇，咱们下次接着讲。"收尾前把今天讲到的最有意思的一件事轻轻提一句，让他带着成就感结束。`;

// ---- 豆包二进制帧协议（官方文档 6561/1594356）----
function frame(msgType, flags, serialization, event, sessionId, payload) {
  const head = Buffer.from([0x11, (msgType << 4) | flags, (serialization << 4), 0x00]);
  const parts = [head];
  const ev = Buffer.alloc(4); ev.writeInt32BE(event); parts.push(ev);
  if (sessionId) {
    const sid = Buffer.from(sessionId);
    const l = Buffer.alloc(4); l.writeInt32BE(sid.length); parts.push(l, sid);
  }
  const pl = Buffer.isBuffer(payload) ? payload : Buffer.from(payload || '');
  const ps = Buffer.alloc(4); ps.writeInt32BE(pl.length); parts.push(ps, pl);
  return Buffer.concat(parts);
}
const textEvent = (event, sessionId, obj) => frame(0b0001, 0b0100, 0b0001, event, sessionId, JSON.stringify(obj || {}));
const audioEvent = (sessionId, pcm) => frame(0b0010, 0b0100, 0b0000, 200, sessionId, pcm);

function parseFrame(buf) {
  if (!Buffer.isBuffer(buf) || buf.length < 8) return null;
  const msgType = buf[1] >> 4, flags = buf[1] & 0x0f, serialization = buf[2] >> 4;
  let off = 4, event = null, sessionId = null, code = null;
  if (msgType === 0b1111) { code = buf.readInt32BE(off); off += 4; }
  if (flags & 0b0100) { event = buf.readInt32BE(off); off += 4; }
  if (event !== null && event >= 100 && off + 4 <= buf.length) {
    const l = buf.readInt32BE(off); off += 4;
    if (l > 0 && l < 200 && off + l <= buf.length) { sessionId = buf.slice(off, off + l).toString(); off += l; }
    else off -= 4;
  }
  if (off + 4 > buf.length) return { msgType, event, code, payload: Buffer.alloc(0) };
  const size = buf.readInt32BE(off); off += 4;
  const payload = buf.slice(off, off + Math.max(0, size));
  let json = null;
  if (serialization === 1 && payload.length) { try { json = JSON.parse(payload.toString()); } catch (e) {} }
  return { msgType, flags, event, sessionId, code, payload, json };
}

async function dataCall(payload) {
  const r = await fetch(DATA_API, { method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(Object.assign({ secret: RT_SECRET }, payload)) });
  return r.json();
}

function volcHeaders() {
  const h = { 'X-Api-Resource-Id': 'volc.speech.dialog', 'X-Api-Connect-Id': crypto.randomUUID() };
  if (process.env.VOLC_APP_ID && process.env.VOLC_ACCESS_KEY) {
    h['X-Api-App-ID'] = process.env.VOLC_APP_ID;
    h['X-Api-Access-Key'] = process.env.VOLC_ACCESS_KEY;
    h['X-Api-App-Key'] = 'PlgvMymc7f3tQnJ6';
  } else {
    h['X-Api-Key'] = process.env.VOLC_API_KEY || '';
  }
  return h;
}

const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, service: 'book-of-life-realtime-relay',
      volcConfigured: !!(process.env.VOLC_API_KEY || process.env.VOLC_APP_ID) }));
    return;
  }
  res.writeHead(404); res.end();
});

const wss = new WebSocket.Server({ server });
wss.on('connection', (client) => {
  let volc = null, sessionId = crypto.randomUUID(), startedAt = 0, capSec = 0, timer = null;
  let who = '', trialId = '', topic = '', finished = false;
  const userTexts = [], chatTexts = [];
  let curAsr = '';
  const send = (obj) => { try { client.send(JSON.stringify(obj)); } catch (e) {} };

  async function finish(reason) {
    if (finished) return; finished = true;
    clearTimeout(timer);
    const usedSec = startedAt ? Math.max(0, Math.round((Date.now() - startedAt) / 1000)) : 0;
    if (curAsr && userTexts[userTexts.length - 1] !== curAsr) userTexts.push(curAsr);
    let result = {};
    try {
      result = await dataCall({ action: 'rtFinish', who, trialId, usedSec,
        transcript: userTexts.join('\n'), chatLog: chatTexts.join('\n'), topic, reason });
    } catch (e) { result = { ok: false, error: 'finish failed' }; }
    send({ type: 'ended', reason, usedSec, leftSec: result.leftSec,
      transcript: userTexts.join('\n'), chatLog: chatTexts.join('\n'), entryId: result.entryId || '' });
    try { if (volc) { volc.send(textEvent(102, sessionId, {})); volc.send(textEvent(2, null, {})); volc.close(); } } catch (e) {}
    try { client.close(); } catch (e) {}
  }

  client.on('message', async (data, isBinary) => {
    if (isBinary) { // 浏览器 PCM 16k s16le
      if (volc && volc.readyState === WebSocket.OPEN && startedAt) {
        try { volc.send(audioEvent(sessionId, Buffer.from(data))); } catch (e) {}
      }
      return;
    }
    let msg; try { msg = JSON.parse(data.toString()); } catch (e) { return; }
    if (msg.type === 'stop') return finish('user-stop');
    if (msg.type !== 'start' || volc) return;
    who = String(msg.who || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 64);
    trialId = String(msg.trialId || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 64);
    topic = String(msg.topic || '').slice(0, 120);
    const identity = String(msg.identity || '').slice(0, 1500);
    // 额度校验（服务端为准）
    let bal;
    try { bal = await dataCall({ action: 'rtBalance', who, trialId }); }
    catch (e) { return send({ type: 'error', error: '额度服务连不上，请稍后再试' }); }
    if (!bal || !bal.ok) return send({ type: 'error', error: (bal && bal.error) || '额度校验失败' });
    if (!(bal.leftSec > 0)) return send({ type: 'no-quota', leftSec: 0 });
    capSec = Math.min(bal.leftSec, 3600);
    volc = new WebSocket(VOLC_URL, { headers: volcHeaders() });
    volc.on('error', (e) => { send({ type: 'error', error: '实时语音服务连接失败' }); finish('volc-error'); });
    volc.on('close', () => { if (startedAt) finish('volc-close'); });
    volc.on('open', () => {
      volc.send(textEvent(1, null, {})); // StartConnection
      const opening = topic
        ? `您好，我是您的传记助手，陪您把这一辈子的故事慢慢聊出来，整理成一本书。今天咱们聊聊${topic}，您想到哪儿讲到哪儿，我听着。`
        : '您好，我是您的传记助手，陪您把这一辈子的故事慢慢聊出来，整理成一本书。今天想聊点什么呢？';
      volc.send(textEvent(100, sessionId, { // StartSession
        asr: { extra: { end_smooth_window_ms: 2800, enable_custom_vad: true, enable_asr_twopass: true } },
        dialog: { bot_name: '传记助手', system_role: PERSONA + (identity ? '\n【讲述人身份卡】' + identity : ''),
          speaking_style: '亲切放松，像家里晚辈陪着聊天，语速适中偏慢，句子短。',
          extra: { model: '1.2.1.1', strict_audit: true } },
        tts: { speaker: process.env.VOLC_SPEAKER || 'zh_female_xiaohe_jupiter_bigtts',
          audio_config: { channel: 1, format: 'pcm_s16le', sample_rate: 24000 } }
      }));
      volc.send(textEvent(300, sessionId, { content: opening })); // SayHello 主动开场
      startedAt = Date.now();
      send({ type: 'ready', leftSec: bal.leftSec, capSec });
      timer = setTimeout(() => finish('quota-cap'), capSec * 1000);
    });
    volc.on('message', (raw) => {
      const f = parseFrame(Buffer.from(raw));
      if (!f) return;
      if (f.msgType === 0b1011 || f.event === 352) { // TTS 音频 PCM 24k s16le
        try { client.send(f.payload); } catch (e) {}
        return;
      }
      const j = f.json || {};
      if (f.event === 450) send({ type: 'user-speaking' }); // ASRInfo：老人开口，浏览器停播报（打断）
      else if (f.event === 451) { // ASRResponse：用户转写
        const results = j.results || (j.result ? [j.result] : []);
        const text = results.map(r => r.text || '').join('') || j.text || '';
        const isFinal = results.some(r => r.is_interim === false || r.definite) || j.is_final;
        if (text) { curAsr = text; send({ type: 'asr', text, final: !!isFinal }); }
        if (isFinal && text) { userTexts.push(text); curAsr = ''; }
      }
      else if (f.event === 459) { if (curAsr) { userTexts.push(curAsr); curAsr = ''; } } // ASREnded
      else if (f.event === 550) { // ChatResponse：助手文本
        const text = j.content || j.text || '';
        if (text) { chatTexts.push(text); send({ type: 'chat', text }); }
      }
      else if (f.event === 359) send({ type: 'tts-ended' });
      else if (f.msgType === 0b1111) { send({ type: 'error', error: '实时语音服务出错' }); finish('volc-error-frame'); }
    });
  });
  client.on('close', () => { if (startedAt) finish('client-close'); });
});

if (require.main === module) server.listen(PORT, () => console.log('relay listening on', PORT));
module.exports = { frame, parseFrame, textEvent, audioEvent };
