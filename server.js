// LAN Customer Support Chat v2 - zero dependencies.  Run:  node server.js
// Features: agent dashboard, live presence/typing, file+media sharing, canned replies,
// internal notes, transfers, ratings, and chats saved to disk (data/ folder).
const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const crypto = require('crypto');

const PORT = +process.env.PORT || 3000;
const AGENT_PASS = process.env.AGENT_PASS || 'agent123';
const MAX_UPLOAD = 25 * 1024 * 1024; // 25 MB per file
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const UP_DIR = path.join(DATA_DIR, 'uploads');
const DB_FILE = path.join(DATA_DIR, 'data.json');
fs.mkdirSync(UP_DIR, { recursive: true });

/* ---------------- storage ---------------- */
const DEFAULT_CANNED = [
  { id: 'c1', title: 'Greeting', shortcut: 'hi', category: 'General', quick: true, text: 'Hi {customer}, thanks for contacting us! My name is {agent}. How can I help you today?' },
  { id: 'c2', title: 'Need more details', shortcut: 'details', category: 'General', quick: true, text: 'Could you please share a few more details so I can look into this for you?' },
  { id: 'c3', title: 'One moment', shortcut: 'wait', category: 'General', quick: true, text: 'Thanks for your patience, {customer}. Please give me a moment while I check this for you.' },
  { id: 'c4', title: 'Order status', shortcut: 'order', category: 'Orders', quick: true, text: 'Could you share your order number? I will check the delivery status right away.' },
  { id: 'c5', title: 'Refund policy', shortcut: 'refund', category: 'Billing', quick: false, text: 'Refunds are processed within 5-7 working days after approval and returned to your original payment method.' },
  { id: 'c6', title: 'Payment failed', shortcut: 'payfail', category: 'Billing', quick: true, text: 'Sorry about the failed payment. Please confirm the amount and time of the attempt, and check whether your bank sent an alert.' },
  { id: 'c7', title: 'Reset password', shortcut: 'reset', category: 'Technical', quick: true, text: 'You can reset your password with the "Forgot password" link on the sign-in page. A reset link will be sent to your email.' },
  { id: 'c8', title: 'Restart & retry', shortcut: 'restart', category: 'Technical', quick: false, text: 'Please close the app completely, reopen it and try again. Let me know if the problem continues.' },
  { id: 'c9', title: 'Apology', shortcut: 'sorry', category: 'General', quick: false, text: 'I am very sorry for the trouble, {customer}. I will do my best to fix this for you quickly.' },
  { id: 'c10', title: 'Escalating', shortcut: 'escalate', category: 'General', quick: false, text: 'I am escalating this to our specialist team. You will receive an update shortly.' },
  { id: 'c11', title: 'Anything else?', shortcut: 'more', category: 'General', quick: true, text: 'Is there anything else I can help you with today?' },
  { id: 'c12', title: 'Closing', shortcut: 'bye', category: 'General', quick: true, text: 'Thank you for chatting with us, {customer}. Have a great day!' },
];

/* ---- simple FAQ bot: edit data/bot.json to change what it says, then restart ---- */
const BOT_FILE = path.join(DATA_DIR, 'bot.json');
const DEFAULT_BOT = {
  name: 'Support Bot',
  greeting: "Hi {name}! 👋 I'm the support bot. Pick a topic below or just type your question. You can ask for a human agent at any time.",
  fallback: 'Sorry, I did not quite get that. Pick a topic below, or tap "Talk to an agent".',
  handoff: "No problem! I'm getting a human agent for you. Please hold on - you are in the queue.",
  faqs: [
    { id: 'hours', title: 'Opening hours', keywords: ['hours', 'open', 'close', 'closing', 'time'], answer: 'We are open Monday to Saturday, 8am to 6pm. Chat support is available during these hours.' },
    { id: 'payment', title: 'Payment problem', keywords: ['payment', 'pay', 'paid', 'charge', 'charged', 'card', 'transfer', 'failed'], answer: 'If a payment failed, please do not pay again yet. Check if your bank sent a debit alert. Failed payments are returned within 24 hours. If money was taken twice, tell an agent your amount and the time.' },
    { id: 'refund', title: 'Refunds', keywords: ['refund', 'money back', 'return', 'cancel'], answer: 'Refunds are processed within 5-7 working days after approval and go back to your original payment method.' },
    { id: 'order', title: 'Order / delivery', keywords: ['order', 'delivery', 'deliver', 'shipping', 'track', 'package', 'parcel'], answer: 'Delivery takes 2-5 working days. Share your order number with an agent and they will check the exact status for you.' },
    { id: 'password', title: 'Reset my password', keywords: ['password', 'login', 'log in', 'sign in', 'forgot', 'locked'], answer: 'Use the "Forgot password" link on the sign-in page. A reset link will be sent to your email. Check your spam folder too.' },
    { id: 'contact', title: 'Contact details', keywords: ['contact', 'phone', 'email', 'address', 'location', 'whatsapp'], answer: 'You can reach us by phone or email during opening hours. Ask an agent for our full contact details.' },
  ],
};
let bot = DEFAULT_BOT;
try {
  const b = JSON.parse(fs.readFileSync(BOT_FILE, 'utf8'));
  if (b && Array.isArray(b.faqs)) bot = { ...DEFAULT_BOT, ...b };
} catch { try { fs.writeFileSync(BOT_FILE, JSON.stringify(DEFAULT_BOT, null, 2)); } catch { /* ignore */ } }
let botEnabled = true;

let canned = DEFAULT_CANNED;
const convos = new Map();
try {
  const d = JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
  if (typeof d.botEnabled === 'boolean') botEnabled = d.botEnabled;
  if (Array.isArray(d.canned)) canned = d.canned;
  if (Array.isArray(d.convos)) d.convos.forEach(c => convos.set(c.id, c));
} catch { /* first run */ }

let saveTimer;
function save(sync) {
  const write = () => {
    const tmp = DB_FILE + '.tmp';
    const data = JSON.stringify({ convos: [...convos.values()], canned, botEnabled });
    if (sync) { fs.writeFileSync(tmp, data); fs.renameSync(tmp, DB_FILE); }
    else fs.writeFile(tmp, data, err => { if (!err) fs.rename(tmp, DB_FILE, () => {}); });
  };
  clearTimeout(saveTimer);
  if (sync) write(); else saveTimer = setTimeout(write, 400);
}

/* ---------------- helpers ---------------- */
const streams = new Set();            // live SSE connections {res, role, id, name}
const agentTokens = new Map();        // token -> {id, name}
const loginFails = new Map();         // ip -> {n, t}
const typingTimers = new Map();

const rid = (n = 6) => crypto.randomBytes(n).toString('hex');
const clean = (s, n) => String(s == null ? '' : s).trim().slice(0, n);
const slug = s => s.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '') || 'agent';
const ipOf = req => String(req.socket.remoteAddress || '').replace(/^::ffff:/, '');
const json = (res, code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(obj)); };

const MIME = {
  png: 'image/png', jpg: 'image/jpeg', jpeg: 'image/jpeg', gif: 'image/gif', webp: 'image/webp', bmp: 'image/bmp',
  mp4: 'video/mp4', webm: 'video/webm', mov: 'video/mp4', m4v: 'video/mp4',
  mp3: 'audio/mpeg', wav: 'audio/wav', ogg: 'audio/ogg', m4a: 'audio/mp4', aac: 'audio/aac',
  pdf: 'application/pdf',
};
const kindOf = mime => mime.startsWith('image/') ? 'image' : mime.startsWith('video/') ? 'video' : mime.startsWith('audio/') ? 'audio' : 'file';

function send(s, event, data) { try { s.res.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`); } catch { /* closed */ } }

function readBody(req) {
  return new Promise(resolve => {
    let b = '';
    req.on('data', c => { b += c; if (b.length > 2e5) req.destroy(); });
    req.on('end', () => { try { resolve(JSON.parse(b || '{}')); } catch { resolve({}); } });
    req.on('error', () => resolve({}));
  });
}

/* ---------------- state broadcasting ---------------- */
const forCustomer = c => ({
  id: c.id, name: c.customer.name, status: c.status, agent: c.agent, agentId: c.agentId,
  createdAt: c.createdAt, rating: c.rating, messages: c.messages.filter(m => m.from !== 'note'),
});
const agentsOnline = () => {
  const m = new Map();
  for (const s of streams) if (s.role === 'agent') m.set(s.id, { id: s.id, name: s.name });
  return [...m.values()];
};
const onlineCustomers = () => [...new Set([...streams].filter(s => s.role === 'customer').map(s => s.id))];
function queuePos(c) {
  if (c.status !== 'open' || c.agentId) return 0;
  const q = [...convos.values()].filter(x => x.status === 'open' && !x.agentId).sort((a, b) => a.createdAt - b.createdAt);
  return q.findIndex(x => x.id === c.id) + 1;
}
function pushMeta() {
  const agents = agentsOnline(), online = onlineCustomers();
  for (const s of streams) {
    if (s.role === 'agent') send(s, 'meta', { agents, online });
    else { const c = convos.get(s.id); send(s, 'meta', { agents, queue: c ? queuePos(c) : 0 }); }
  }
}
function pushConvo(c) {
  const pub = forCustomer(c);
  for (const s of streams) {
    if (s.role === 'agent') send(s, 'convo', c);
    else if (s.id === c.id) send(s, 'convo', pub);
  }
  pushMeta();
  save();
}
function addMessage(c, m) {
  m.id = rid(5); m.time = Date.now();
  c.messages.push(m);
  if (m.from === 'customer') {
    if (!c.firstCustomerAt) c.firstCustomerAt = m.time;
    if (!c.awaitingSince) c.awaitingSince = m.time;
  } else if (m.from === 'agent') {
    if (!c.firstResponseAt && c.firstCustomerAt) c.firstResponseAt = m.time;
    c.awaitingSince = null;
  }
  return m;
}
const sys = (c, text) => addMessage(c, { from: 'system', name: 'System', text });
/* ---- bot brain ---- */
const botActive = c => botEnabled && c.status === 'open' && !c.agentId && !c.botOff;
const botMenu = () => bot.faqs.slice(0, 6).map(f => ({ id: 'faq:' + f.id, label: f.title })).concat([{ id: 'agent', label: '👤 Talk to an agent' }]);
function botAnswer(c, inp) {
  const fill = t => String(t).replaceAll('{name}', c.customer.name.split(' ')[0]);
  const after = [{ id: 'thanks', label: '👍 That helped' }, { id: 'menu', label: 'More topics' }, { id: 'agent', label: '👤 Talk to an agent' }];
  const id = inp.choice, text = inp.text || '';
  if (id === 'agent' || (!id && /\b(agent|human|person|representative|operator|someone)\b/i.test(text)))
    return { handoff: true, text: fill(bot.handoff) + (agentsOnline().length ? '' : ' Our team is offline right now, but your message is saved and we will reply as soon as someone is back.') };
  if (id === 'menu') return { text: 'Sure! What would you like to know?', options: botMenu() };
  if (id === 'thanks') return { text: 'Glad I could help! Anything else?', options: botMenu() };
  if (id && id.startsWith('faq:')) { const f = bot.faqs.find(x => 'faq:' + x.id === id); if (f) return { text: fill(f.answer), options: after }; }
  if (!id) {
    if (/^\s*(hi|hello|hey|good (morning|afternoon|evening))\b/i.test(text)) return { kind: 'greet', text: fill(bot.greeting), options: botMenu() };
    if (/\bthank/i.test(text)) return { text: "You're welcome! Anything else I can help with?", options: botMenu() };
    const t = ' ' + text.toLowerCase().replace(/[^a-z0-9 ]+/g, ' ') + ' ';
    let best = null, score = 0;
    for (const f of bot.faqs) { let s = 0; for (const k of f.keywords || []) if (t.includes(' ' + String(k).toLowerCase())) s++; if (s > score) { score = s; best = f; } }
    if (best) return { text: fill(best.answer), options: after };
  }
  return { text: fill(bot.fallback), options: botMenu() };
}
function botApply(c, r) {
  if (r.handoff) { c.botOff = true; c.wantsAgent = true; }
  setTyping(c, 'agent', bot.name, true);
  setTimeout(() => {
    setTyping(c, 'agent', bot.name, false);
    if (c.status !== 'open' || c.agentId) return;
    addMessage(c, { from: 'bot', name: bot.name, text: r.text, options: r.options });
    pushConvo(c);
  }, 700);
}

function claim(c, ag) {
  if (c.agentId) return;
  c.wantsAgent = false;
  c.agentId = ag.id; c.agent = ag.name;
  sys(c, `${ag.name} joined the chat.`);
}
function setTyping(c, who, name, on) {
  const key = c.id + ':' + who;
  clearTimeout(typingTimers.get(key));
  if (on) typingTimers.set(key, setTimeout(() => setTyping(c, who, name, false), 4500));
  for (const s of streams) {
    if (s.role === 'agent') send(s, 'typing', { convoId: c.id, who, name, on });
    else if (s.id === c.id && who === 'agent') send(s, 'typing', { convoId: c.id, who, name, on });
  }
}

/* ---------------- routes ---------------- */
async function route(req, res) {
  const url = new URL(req.url, 'http://x');
  const p = url.pathname;

  if (req.method === 'GET' && p === '/') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
    return res.end(fs.readFileSync(path.join(__dirname, 'public', 'index.html')));
  }
  if (p === '/favicon.ico') { res.writeHead(204); return res.end(); }

  /* ----- uploaded files ----- */
  if (req.method === 'GET' && p.startsWith('/files/')) {
    const id = p.slice(7);
    if (!/^[a-f0-9]{24}(\.[a-z0-9]{1,8})?$/.test(id)) { res.writeHead(404); return res.end(); }
    const file = path.join(UP_DIR, id);
    let st; try { st = fs.statSync(file); } catch { res.writeHead(404); return res.end('Not found'); }
    const ext = path.extname(id).slice(1);
    const mime = MIME[ext] || 'application/octet-stream';
    const inline = !!MIME[ext] && url.searchParams.get('dl') !== '1';
    const name = clean(url.searchParams.get('n'), 120).replace(/[\r\n"\\]/g, '_') || id;
    const headers = {
      'Content-Type': mime, 'Accept-Ranges': 'bytes', 'X-Content-Type-Options': 'nosniff',
      'Cache-Control': 'private, max-age=86400',
      'Content-Disposition': `${inline ? 'inline' : 'attachment'}; filename*=UTF-8''${encodeURIComponent(name)}`,
    };
    let start = 0, end = st.size - 1, code = 200;
    const r = req.headers.range && /^bytes=(\d*)-(\d*)$/.exec(req.headers.range);
    if (r) {
      if (r[1] === '' && r[2] !== '') start = Math.max(0, st.size - +r[2]);
      else { start = r[1] ? +r[1] : 0; if (r[2]) end = Math.min(+r[2], end); }
      if (start > end || start >= st.size) { res.writeHead(416, { 'Content-Range': `bytes */${st.size}` }); return res.end(); }
      code = 206; headers['Content-Range'] = `bytes ${start}-${end}/${st.size}`;
    }
    headers['Content-Length'] = end - start + 1;
    res.writeHead(code, headers);
    return fs.createReadStream(file, { start, end }).pipe(res);
  }

  /* ----- live event stream ----- */
  if (req.method === 'GET' && p === '/events') {
    const role = url.searchParams.get('role');
    let stream, initData;
    if (role === 'agent') {
      const ag = agentTokens.get(url.searchParams.get('token'));
      if (!ag) { res.writeHead(401); return res.end('Not signed in'); }
      stream = { res, role, id: ag.id, name: ag.name };
      initData = () => ({ me: ag, convos: [...convos.values()], canned, agents: agentsOnline(), online: onlineCustomers(), bot: botEnabled });
    } else if (role === 'customer') {
      const c = convos.get(url.searchParams.get('id'));
      if (!c) { res.writeHead(404); return res.end('Unknown chat'); }
      stream = { res, role, id: c.id, name: c.customer.name };
      initData = () => ({ convo: forCustomer(c), agents: agentsOnline(), queue: queuePos(c) });
    } else { res.writeHead(400); return res.end('bad role'); }

    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache, no-transform', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
    res.write('retry: 2000\n\n');
    streams.add(stream);
    send(stream, 'init', initData());
    pushMeta();
    const ping = setInterval(() => { try { res.write(': ping\n\n'); } catch { /* closed */ } }, 15000);
    req.on('close', () => {
      clearInterval(ping);
      streams.delete(stream);
      if (role === 'customer') {
        const c = convos.get(stream.id);
        if (c && !onlineCustomers().includes(c.id)) { c.lastSeenAt = Date.now(); setTyping(c, 'customer', c.customer.name, false); pushConvo(c); return; }
      }
      pushMeta();
    });
    return;
  }

  /* ----- file upload (raw body) ----- */
  if (req.method === 'POST' && p === '/api/upload') {
    const h = req.headers;
    const c = convos.get(h['x-convo']);
    let from, name;
    if (h['x-role'] === 'agent') {
      const ag = agentTokens.get(h['x-token']);
      if (!ag || !c) { req.resume(); return json(res, 403, { error: 'not allowed' }); }
      from = 'agent'; name = ag.name;
    } else if (h['x-role'] === 'customer' && c) { from = 'customer'; name = c.customer.name; }
    else { req.resume(); return json(res, 403, { error: 'not allowed' }); }
    if (c.status !== 'open') { req.resume(); return json(res, 400, { error: 'chat closed' }); }
    const len = +h['content-length'] || 0;
    if (!len || len > MAX_UPLOAD) { req.resume(); return json(res, 413, { error: 'too large' }); }

    let orig = 'file', caption = '';
    try { orig = clean(decodeURIComponent(h['x-filename'] || 'file'), 120); caption = clean(decodeURIComponent(h['x-caption'] || ''), 1000); } catch { /* keep defaults */ }
    orig = orig.replace(/[\\/:*?"<>|\r\n]/g, '_') || 'file';
    const ext = path.extname(orig).slice(1).toLowerCase().replace(/[^a-z0-9]/g, '').slice(0, 8);
    const id = rid(12) + (ext ? '.' + ext : '');
    const dest = path.join(UP_DIR, id);
    const ws = fs.createWriteStream(dest);
    let size = 0, failed = false;
    const fail = (code, msg) => { if (failed) return; failed = true; ws.destroy(); fs.unlink(dest, () => {}); json(res, code, { error: msg }); };
    req.on('data', ch => { size += ch.length; if (size > MAX_UPLOAD) { req.unpipe(ws); fail(413, 'too large'); req.destroy(); } });
    req.on('error', () => fail(400, 'upload failed'));
    req.pipe(ws);
    ws.on('error', () => fail(500, 'save failed'));
    ws.on('finish', () => {
      if (failed) return;
      const mime = MIME[ext] || 'application/octet-stream';
      if (from === 'agent') claim(c, agentTokens.get(h['x-token']));
      const msg = addMessage(c, { from, name, agentId: from === 'agent' ? agentTokens.get(h['x-token']).id : undefined, text: caption, att: { id, name: orig, size, kind: kindOf(mime) } });
      setTyping(c, from, name, false);
      pushConvo(c);
      json(res, 200, { ok: true, id: msg.id });
    });
    return;
  }

  if (req.method !== 'POST') { res.writeHead(404); return res.end('Not found'); }
  const b = await readBody(req);
  const agentOf = () => agentTokens.get(b.token);

  if (p === '/api/login') {
    const ip = ipOf(req), f = loginFails.get(ip);
    if (f && f.n >= 8 && Date.now() - f.t < 60000) return json(res, 429, { error: 'Too many attempts. Wait a minute.' });
    const name = clean(b.name, 30);
    if (!name) return json(res, 400, { error: 'Enter your name' });
    if (b.pass !== AGENT_PASS) {
      loginFails.set(ip, { n: (f && Date.now() - f.t < 60000 ? f.n : 0) + 1, t: Date.now() });
      return json(res, 401, { error: 'Wrong agent password' });
    }
    loginFails.delete(ip);
    const token = rid(16);
    agentTokens.set(token, { id: slug(name), name });
    return json(res, 200, { token, id: slug(name), name });
  }

  if (p === '/api/session') {
    const ag = agentOf();
    return ag ? json(res, 200, ag) : json(res, 401, { error: 'expired' });
  }

  if (p === '/api/start') {
    const existing = convos.get(b.id);
    if (existing) return json(res, 200, { id: existing.id });
    const name = clean(b.name, 40);
    if (!name) return json(res, 400, { error: 'Please enter your name' });
    const c = {
      id: rid(10), customer: { name, email: clean(b.email, 80), phone: clean(b.phone, 30), topic: clean(b.topic, 40) },
      ip: ipOf(req), ua: clean(req.headers['user-agent'], 250), status: 'open', agent: null, agentId: null,
      createdAt: Date.now(), firstCustomerAt: null, firstResponseAt: null, awaitingSince: null, closedAt: null,
      lastSeenAt: null, rating: null, ratingComment: '', messages: [],
    };
    convos.set(c.id, c);
    sys(c, `Thanks for contacting us, ${name.split(' ')[0]}! An agent will be with you shortly.`);
    if (!agentsOnline().length) sys(c, 'Our team is offline right now. Leave your message and we will reply as soon as someone is back.');
    if (botActive(c)) addMessage(c, { from: 'bot', name: bot.name, text: bot.greeting.replaceAll('{name}', name.split(' ')[0]), options: botMenu() });
    const first = clean(b.message, 2000);
    if (first) addMessage(c, { from: 'customer', name, text: first });
    pushConvo(c);
    if (first && botActive(c)) { const r = botAnswer(c, { text: first }); if (r.kind !== 'greet') botApply(c, r); }
    return json(res, 200, { id: c.id });
  }

  if (p === '/api/send') {
    const c = convos.get(b.convoId);
    const text = clean(b.text, 2000);
    if (!c || !text) return json(res, 400, { error: 'bad request' });
    if (b.role === 'agent') {
      const ag = agentOf(); if (!ag) return json(res, 401, { error: 'expired' });
      if (b.note) addMessage(c, { from: 'note', name: ag.name, agentId: ag.id, text });
      else {
        if (c.status !== 'open') return json(res, 400, { error: 'chat closed' });
        claim(c, ag);
        addMessage(c, { from: 'agent', name: ag.name, agentId: ag.id, text });
        setTyping(c, 'agent', ag.name, false);
      }
    } else if (b.role === 'customer') {
      if (c.status !== 'open') return json(res, 400, { error: 'chat closed' });
      addMessage(c, { from: 'customer', name: c.customer.name, text });
      setTyping(c, 'customer', c.customer.name, false);
      if (botActive(c)) botApply(c, botAnswer(c, { text }));
    } else return json(res, 400, { error: 'bad role' });
    pushConvo(c);
    return json(res, 200, { ok: true });
  }

  /* customer taps one of the bot's buttons */
  if (p === '/api/botchoice') {
    const c = convos.get(b.convoId);
    if (!c || !botActive(c)) return json(res, 400, { error: 'The bot is not available right now' });
    const last = c.messages[c.messages.length - 1];
    const opt = ((last && last.from === 'bot' && last.options) || []).find(o => o.id === b.optionId);
    if (!opt) return json(res, 400, { error: 'That option has expired' });
    addMessage(c, { from: 'customer', name: c.customer.name, text: opt.label.replace(/^[^A-Za-z0-9]+/, '') });
    botApply(c, botAnswer(c, { choice: opt.id }));
    pushConvo(c);
    return json(res, 200, { ok: true });
  }

  /* agents switch the bot on/off */
  if (p === '/api/bot') {
    if (!agentOf()) return json(res, 401, { error: 'expired' });
    botEnabled = !!b.enabled;
    for (const s of streams) if (s.role === 'agent') send(s, 'bot', { enabled: botEnabled });
    save();
    return json(res, 200, { ok: true });
  }

  /* edit or delete a message you sent */
  if (p === '/api/msg') {
    const c = convos.get(b.convoId);
    const m = c && c.messages.find(x => x.id === b.msgId);
    if (!m || m.deleted) return json(res, 404, { error: 'Message not found' });
    let allowed = false;
    if (b.role === 'agent') {
      const ag = agentOf(); if (!ag) return json(res, 401, { error: 'expired' });
      allowed = (m.from === 'agent' || m.from === 'note') && (m.agentId ? m.agentId === ag.id : m.name === ag.name);
    } else if (b.role === 'customer') allowed = m.from === 'customer';
    if (!allowed) return json(res, 403, { error: 'You can only change your own messages' });
    if (m.from !== 'note' && c.status !== 'open') return json(res, 400, { error: 'This chat has ended' });
    if (b.action === 'edit') {
      const t = clean(b.text, 2000);
      if (!t && !m.att) return json(res, 400, { error: 'Message cannot be empty' });
      if (t !== m.text) { m.text = t; m.edited = Date.now(); }
    } else if (b.action === 'delete') {
      if (m.att && /^[a-f0-9]{24}(\.[a-z0-9]{1,8})?$/.test(m.att.id)) fs.unlink(path.join(UP_DIR, m.att.id), () => {});
      m.deleted = true; m.deletedAt = Date.now(); m.text = ''; delete m.att;
    } else return json(res, 400, { error: 'bad request' });
    // recompute "waiting for reply" after a customer message disappears
    let since = null;
    if (c.status === 'open') for (let i = c.messages.length - 1; i >= 0; i--) {
      const x = c.messages[i];
      if (x.deleted || x.from === 'system' || x.from === 'note') continue;
      if (x.from === 'customer') since = x.time; else break;
    }
    c.awaitingSince = since;
    pushConvo(c);
    return json(res, 200, { ok: true });
  }

  if (p === '/api/typing') {
    const c = convos.get(b.convoId); if (!c) return json(res, 404, {});
    if (b.role === 'agent') { const ag = agentOf(); if (!ag) return json(res, 401, {}); setTyping(c, 'agent', ag.name, !!b.on); }
    else if (b.role === 'customer') setTyping(c, 'customer', c.customer.name, !!b.on);
    return json(res, 200, { ok: true });
  }

  if (p === '/api/close') {
    const c = convos.get(b.convoId), ag = agentOf();
    if (!c || !ag) return json(res, 400, { error: 'bad request' });
    if (c.status === 'open') {
      c.status = 'closed'; c.closedAt = Date.now(); c.awaitingSince = null;
      sys(c, `${ag.name} ended the chat. Thanks for contacting us!`);
      setTyping(c, 'agent', ag.name, false);
      pushConvo(c);
    }
    return json(res, 200, { ok: true });
  }

  if (p === '/api/transfer') {
    const c = convos.get(b.convoId), ag = agentOf();
    if (!c || !ag || c.status !== 'open') return json(res, 400, { error: 'bad request' });
    const target = b.to === ag.id ? ag : agentsOnline().find(a => a.id === b.to);
    if (!target) return json(res, 400, { error: 'That agent is not online' });
    const from = c.agent;
    c.agentId = target.id; c.agent = target.name;
    sys(c, target.id === ag.id ? `${ag.name} joined the chat.` : `Chat transferred${from ? ' from ' + from : ''} to ${target.name}.`);
    pushConvo(c);
    return json(res, 200, { ok: true });
  }

  if (p === '/api/rate') {
    const c = convos.get(b.convoId), n = Math.round(+b.rating);
    if (!c || c.status !== 'closed' || c.rating || !(n >= 1 && n <= 5)) return json(res, 400, { error: 'bad request' });
    c.rating = n; c.ratingComment = clean(b.comment, 300);
    pushConvo(c);
    return json(res, 200, { ok: true });
  }

  if (p === '/api/canned') {
    if (!agentOf()) return json(res, 401, { error: 'expired' });
    if (b.action === 'delete') canned = canned.filter(x => x.id !== b.id);
    else if (b.action === 'save' && b.item) {
      const it = {
        id: /^[a-z0-9]{1,16}$/.test(b.item.id || '') ? b.item.id : 'c' + rid(4),
        title: clean(b.item.title, 40), text: clean(b.item.text, 1000),
        shortcut: clean(b.item.shortcut, 16).toLowerCase().replace(/[^a-z0-9-]/g, ''),
        category: clean(b.item.category, 20) || 'General', quick: !!b.item.quick,
      };
      if (!it.title || !it.text) return json(res, 400, { error: 'Title and message are required' });
      const i = canned.findIndex(x => x.id === it.id);
      if (i >= 0) canned[i] = it; else canned.push(it);
    } else return json(res, 400, { error: 'bad request' });
    for (const s of streams) if (s.role === 'agent') send(s, 'canned', canned);
    save();
    return json(res, 200, { ok: true });
  }

  json(res, 404, { error: 'not found' });
}

const server = http.createServer((req, res) => {
  route(req, res).catch(e => { console.error(e); try { json(res, 500, { error: 'server error' }); } catch { /* ignore */ } });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log('\n  Support chat running!\n');
  console.log(`  This computer:  http://localhost:${PORT}`);
  for (const list of Object.values(os.networkInterfaces()))
    for (const i of list || [])
      if (i.family === 'IPv4' && !i.internal) console.log(`  On your LAN:    http://${i.address}:${PORT}   <- open this on other devices`);
  console.log(`\n  Agent password: ${AGENT_PASS}`);
  console.log(`  Chats are saved in: ${DATA_DIR}\n`);
});

for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, () => { save(true); process.exit(0); });
