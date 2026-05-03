import http from 'node:http';
import { URL } from 'node:url';
import fs from 'node:fs';
import path from 'node:path';
import { TikTokLiveConnection, WebcastEvent } from 'tiktok-live-connector';

const PORT = Number(process.env.PORT || 8787);
const PERSIST_FILE = path.join(process.cwd(), 'dashboard-streams.json');
const AVATAR_DIR = path.join(process.cwd(), 'avatars');
const GIFT_MAP_FILE = path.join(process.cwd(), 'gift-coins.json');
const sessionId = process.env.TIKTOK_SESSIONID;
const targetIdc = process.env.TIKTOK_TT_TARGET_IDC;
const useAuth = Boolean(sessionId && targetIdc);

const streams = new Map();
const sseClients = new Set();
const avatarDownloads = new Map();
let giftCoinsByName = new Map();
let giftCoinsById = new Map();

try {
  if (!fs.existsSync(AVATAR_DIR)) fs.mkdirSync(AVATAR_DIR, { recursive: true });
} catch {}

function normalizeGiftName(name) {
  return String(name || '')
    .toLowerCase()
    .replace(/['’]/g, '')
    .replace(/[^a-z0-9]+/g, ' ')
    .trim();
}

function loadGiftCoinMapping() {
  try {
    if (!fs.existsSync(GIFT_MAP_FILE)) return;
    const raw = fs.readFileSync(GIFT_MAP_FILE, 'utf-8');
    const parsed = JSON.parse(raw);
    giftCoinsByName = new Map();
    giftCoinsById = new Map();
    for (const row of parsed?.gifts || []) {
      const coins = Number(row.coins || 0);
      if (!Number.isFinite(coins) || coins <= 0) continue;
      if (row.name) giftCoinsByName.set(normalizeGiftName(row.name), coins);
      if (row.giftId !== undefined && row.giftId !== null) giftCoinsById.set(String(row.giftId), coins);
    }
    console.log(`Loaded gift coin mapping: names=${giftCoinsByName.size} ids=${giftCoinsById.size}`);
  } catch (err) {
    console.error('Failed to load gift-coins.json:', err?.message || err);
  }
}

function loadPersistedUsernames() {
  try {
    if (!fs.existsSync(PERSIST_FILE)) return [];
    const raw = fs.readFileSync(PERSIST_FILE, 'utf-8');
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed?.usernames)) return [];
    return parsed.usernames
      .map((u) => (typeof u === 'string' ? u.trim().replace(/^@/, '') : ''))
      .filter(Boolean);
  } catch {
    return [];
  }
}

function persistUsernames() {
  try {
    const payload = {
      usernames: [...streams.keys()],
      updatedAt: nowIso(),
    };
    fs.writeFileSync(PERSIST_FILE, JSON.stringify(payload, null, 2), 'utf-8');
  } catch (err) {
    console.error('Failed to persist stream list:', err?.message || err);
  }
}

function nowIso() {
  return new Date().toISOString();
}

function createStreamState(username) {
  return {
    username,
    status: 'connecting',
    connected: false,
    roomId: null,
    createdAt: nowIso(),
    counters: {
      chat: 0,
      gifts: 0,
      viewerEvents: 0,
      giftCoins: 0,
    },
    last: {
      viewerCount: null,
      gift: null,
      chat: null,
      error: null,
      updatedAt: nowIso(),
    },
    recentChats: [],
    recentGifts: [],
    giftsByType: new Map(),
    connection: null,
  };
}

function publicStreamState(state) {
  return {
    username: state.username,
    status: state.status,
    connected: state.connected,
    roomId: state.roomId,
    createdAt: state.createdAt,
    counters: state.counters,
    last: state.last,
    recentChats: state.recentChats,
    recentGifts: state.recentGifts,
    giftsByType: [...state.giftsByType.values()].sort((a, b) => b.count - a.count),
  };
}

function aggregatedTotals() {
  let chat = 0;
  let gifts = 0;
  let viewerEvents = 0;
  let giftCoins = 0;
  for (const state of streams.values()) {
    chat += state.counters.chat;
    gifts += state.counters.gifts;
    viewerEvents += state.counters.viewerEvents;
    giftCoins += state.counters.giftCoins || 0;
  }
  return { chat, gifts, viewerEvents, giftCoins, streams: streams.size };
}

function snapshot() {
  const combinedGiftMap = new Map();
  for (const s of streams.values()) {
    for (const g of s.giftsByType.values()) {
      const key = `${g.giftId}|${g.giftName}`;
      const prev = combinedGiftMap.get(key) ?? {
        giftId: g.giftId,
        giftName: g.giftName,
        count: 0,
        quantity: 0,
        coins: 0,
      };
      prev.count += g.count;
      prev.quantity += g.quantity;
      prev.coins += g.coins || 0;
      combinedGiftMap.set(key, prev);
    }
  }
  return {
    totals: aggregatedTotals(),
    combinedGiftsByType: [...combinedGiftMap.values()].sort((a, b) => b.count - a.count),
    streams: [...streams.values()].map(publicStreamState),
    ts: nowIso(),
  };
}

function broadcast(event, payload) {
  const msg = `event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`;
  for (const res of sseClients) {
    res.write(msg);
  }
}

function parseGift(data) {
  const user = data?.user?.uniqueId || data?.user?.displayId || data?.user?.nickname || 'unknown_user';
  const giftName = data?.giftName || data?.gift?.name || data?.extendedGiftInfo?.name || 'unknown';
  const giftId = data?.giftId ?? data?.gift?.id ?? 'unknown';
  const repeatCount = Number(data?.repeatCount ?? 1);
  return { user, giftName, giftId, repeatCount };
}

function resolveGiftCoins(giftId, giftName, repeatCount) {
  const byId = giftCoinsById.get(String(giftId));
  const byName = giftCoinsByName.get(normalizeGiftName(giftName));
  const unit = byId ?? byName ?? 0;
  return unit * Number(repeatCount || 1);
}

function toSafeName(input) {
  return String(input || 'unknown').replace(/[^a-zA-Z0-9._-]/g, '_').slice(0, 120);
}

function avatarExtFromType(contentType, fallbackUrl) {
  const ct = String(contentType || '').toLowerCase();
  if (ct.includes('webp')) return '.webp';
  if (ct.includes('png')) return '.png';
  if (ct.includes('jpeg') || ct.includes('jpg')) return '.jpg';
  if (ct.includes('gif')) return '.gif';
  const noQuery = String(fallbackUrl || '').split('?')[0];
  const ext = path.extname(noQuery).toLowerCase();
  if (ext && ['.webp', '.png', '.jpg', '.jpeg', '.gif'].includes(ext)) return ext === '.jpeg' ? '.jpg' : ext;
  return '.jpg';
}

async function ensureAvatarDownloaded(userKey, avatarUrl) {
  if (!userKey || !avatarUrl) return null;
  const key = `${userKey}|${avatarUrl}`;
  if (avatarDownloads.has(key)) return avatarDownloads.get(key);

  const promise = (async () => {
    try {
      const res = await fetch(avatarUrl);
      if (!res.ok) return null;
      const buffer = Buffer.from(await res.arrayBuffer());
      const ext = avatarExtFromType(res.headers.get('content-type'), avatarUrl);
      const fileName = `${toSafeName(userKey)}${ext}`;
      const filePath = path.join(AVATAR_DIR, fileName);
      fs.writeFileSync(filePath, buffer);
      return `/avatars/${encodeURIComponent(fileName)}`;
    } catch {
      return null;
    }
  })();

  avatarDownloads.set(key, promise);
  return promise;
}

async function addStream(usernameInput) {
  const username = usernameInput.trim().replace(/^@/, '');
  if (!username) throw new Error('Invalid username');
  if (streams.has(username)) return streams.get(username);

  const state = createStreamState(username);
  streams.set(username, state);
  persistUsernames();

  const connection = new TikTokLiveConnection(username, {
    processInitialData: false,
    fetchRoomInfoOnConnect: true,
    authenticateWs: useAuth,
    useMobile: useAuth,
    session: useAuth
      ? {
          cookie: {
            type: 'cookie',
            value: {
              sessionId,
              ttTargetIdc: targetIdc,
            },
          },
        }
      : undefined,
  });

  state.connection = connection;

  const markConnected = () => {
    if (!state.connected) {
      state.connected = true;
      state.status = 'connected';
      state.last.updatedAt = nowIso();
      broadcast('snapshot', snapshot());
    }
  };

  connection.on(WebcastEvent.CONNECTED, (info) => {
    state.connected = true;
    state.status = 'connected';
    state.roomId = info.roomId;
    state.last.updatedAt = nowIso();
    broadcast('snapshot', snapshot());
  });

  connection.on(WebcastEvent.CHAT, (msg) => {
    markConnected();
    state.counters.chat += 1;
    const chatUser = msg?.user?.uniqueId || msg?.user?.displayId || msg?.user?.nickname || msg?.user?.id || 'unknown_user';
    const avatarUrl = msg?.user?.avatarThumb?.urlList?.[0] || null;
    const chatEvent = {
      ts: nowIso(),
      user: chatUser,
      text: msg?.comment || msg?.content || '',
      avatarLocal: null,
      avatarRemote: avatarUrl,
    };
    if (avatarUrl) {
      ensureAvatarDownloaded(chatUser, avatarUrl).then((localPath) => {
        if (!localPath) return;
        chatEvent.avatarLocal = localPath;
      });
    }
    state.last.chat = chatEvent;
    state.recentChats.unshift(chatEvent);
    if (state.recentChats.length > 100) state.recentChats.length = 100;
    state.last.updatedAt = nowIso();
  });

  connection.on(WebcastEvent.GIFT, (msg) => {
    markConnected();
    state.counters.gifts += 1;
    const giftEvent = { ts: nowIso(), ...parseGift(msg) };
    giftEvent.coins = resolveGiftCoins(giftEvent.giftId, giftEvent.giftName, giftEvent.repeatCount);
    state.last.gift = giftEvent;
    state.recentGifts.unshift(giftEvent);
    if (state.recentGifts.length > 50) state.recentGifts.length = 50;
    const giftTypeKey = `${giftEvent.giftId}|${giftEvent.giftName}`;
    const prevType = state.giftsByType.get(giftTypeKey) ?? {
      giftId: giftEvent.giftId,
      giftName: giftEvent.giftName,
      count: 0,
      quantity: 0,
      coins: 0,
    };
    prevType.count += 1;
    prevType.quantity += Number(giftEvent.repeatCount || 1);
    prevType.coins += Number(giftEvent.coins || 0);
    state.giftsByType.set(giftTypeKey, prevType);
    state.counters.giftCoins += Number(giftEvent.coins || 0);
    state.last.updatedAt = nowIso();
  });

  connection.on(WebcastEvent.ROOM_USER, (msg) => {
    markConnected();
    state.counters.viewerEvents += 1;
    state.last.viewerCount = msg?.viewerCount ?? msg?.total ?? null;
    state.last.updatedAt = nowIso();
  });

  connection.on(WebcastEvent.ERROR, (err) => {
    state.last.error = String(err?.message || err);
    state.status = 'error';
    state.last.updatedAt = nowIso();
    broadcast('snapshot', snapshot());
  });

  connection.on('disconnected', () => {
    state.connected = false;
    state.status = 'disconnected';
    state.last.updatedAt = nowIso();
    broadcast('snapshot', snapshot());
  });

  try {
    await connection.connect();
  } catch (err) {
    state.last.error = String(err?.message || err);
    state.status = 'error';
    state.last.updatedAt = nowIso();
  }

  broadcast('snapshot', snapshot());
  return state;
}

function removeStream(usernameInput) {
  const username = usernameInput.trim().replace(/^@/, '');
  const state = streams.get(username);
  if (!state) return false;
  try {
    state.connection?.disconnect();
  } catch {}
  streams.delete(username);
  persistUsernames();
  broadcast('snapshot', snapshot());
  return true;
}

loadGiftCoinMapping();

setInterval(() => {
  broadcast('snapshot', snapshot());
}, 1000);

const html = `<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>TikTok Multi-Stream Monitor</title>
  <style>
    :root { --bg:#0b1020; --card:#121a33; --ink:#e8edff; --muted:#9eb0e6; --ok:#5ce1a8; --bad:#ff7b7b; --accent:#6ea8fe; }
    * { box-sizing: border-box; }
    body { margin:0; font-family: ui-sans-serif,Segoe UI,Roboto,Arial; background: radial-gradient(circle at 20% 0%, #1a2450, var(--bg) 45%); color:var(--ink); }
    .wrap { max-width:1100px; margin:24px auto; padding:0 16px; }
    .row { display:flex; gap:12px; flex-wrap:wrap; align-items:center; }
    .card { background:rgba(18,26,51,.9); border:1px solid #2d3b6d; border-radius:12px; padding:12px; }
    .totals { display:grid; grid-template-columns:repeat(5,minmax(0,1fr)); gap:10px; margin:14px 0; }
    .kpi { text-align:center; padding:10px; background:#162146; border-radius:10px; }
    .kpi b { display:block; font-size:24px; }
    input,button { border-radius:10px; border:1px solid #3a4f8d; background:#111a3a; color:var(--ink); padding:10px 12px; }
    button { cursor:pointer; background:#22408d; }
    .grid { display:grid; grid-template-columns: 1fr 1fr; gap:12px; }
    .stream { padding:10px; border:1px solid #2a3a6a; border-radius:10px; cursor:pointer; }
    .stream.active { outline:2px solid var(--accent); }
    .muted { color:var(--muted); font-size:12px; }
    .ok { color:var(--ok); } .bad { color:var(--bad); }
    .chat-row { display:flex; align-items:flex-start; gap:8px; margin-bottom:6px; }
    .avatar { width:24px; height:24px; border-radius:999px; object-fit:cover; background:#22305e; flex:0 0 auto; border:1px solid #39508f; }
    @media (max-width:800px){ .grid,.totals { grid-template-columns:1fr; } }
  </style>
</head>
<body>
  <div class="wrap">
    <h2>TikTok Multi-Stream Monitor</h2>
    <div class="row" style="margin-bottom:10px">
      <button id="tabOverview">Overview</button>
      <button id="tabAnalytics">Analytics</button>
    </div>
    <div id="overviewView">
    <div class="row card">
      <input id="username" placeholder="add stream username (e.g. bacgau1989)" style="flex:1;min-width:260px" />
      <button id="addBtn">Add Stream</button>
    </div>
    <div class="totals">
      <div class="kpi"><span class="muted">Streams</span><b id="tStreams">0</b></div>
      <div class="kpi"><span class="muted">Total Chats</span><b id="tChat">0</b></div>
      <div class="kpi"><span class="muted">Total Gifts</span><b id="tGifts">0</b></div>
      <div class="kpi"><span class="muted">Viewer Updates</span><b id="tViewers">0</b></div>
      <div class="kpi"><span class="muted">Total Gift Coins</span><b id="tGiftCoins">0</b></div>
    </div>
    <div class="grid">
      <div class="card">
        <h3>Streams</h3>
        <div id="streams"></div>
      </div>
      <div class="card">
        <h3>Details</h3>
        <div id="details" class="muted">Select a stream.</div>
      </div>
    </div>
    <div class="card" style="margin-top:12px">
      <h3>Combined Gift Types</h3>
      <div id="combinedGifts" class="muted"></div>
    </div>
    </div>
    <div id="analyticsView" class="card" style="display:none">
      <h3>Analytics Graph</h3>
      <div class="muted">Live counters over time (last ~5 minutes).</div>
      <canvas id="analyticsCanvas" width="1000" height="360" style="width:100%;max-width:100%;margin-top:10px;background:#0f1735;border-radius:8px"></canvas>
      <div id="analyticsLegend" class="muted" style="margin-top:8px"></div>
    </div>
  </div>
  <script>
    let state = { totals: {}, streams: [], combinedGiftsByType: [] };
    let selected = null;
    let activeTab = 'overview';
    const analyticsSeries = [];
    const MAX_POINTS = 300;
    const el = (id) => document.getElementById(id);

    function render() {
      el('tStreams').textContent = state.totals.streams ?? 0;
      el('tChat').textContent = state.totals.chat ?? 0;
      el('tGifts').textContent = state.totals.gifts ?? 0;
      el('tViewers').textContent = state.totals.viewerEvents ?? 0;
      el('tGiftCoins').textContent = state.totals.giftCoins ?? 0;

      const streamsEl = el('streams');
      streamsEl.innerHTML = '';
      for (const s of state.streams) {
        const div = document.createElement('div');
        div.className = 'stream' + (selected === s.username ? ' active' : '');
        const statusText = s.status || (s.connected ? 'connected' : 'offline');
        const statusClass = statusText === 'connected' ? 'ok' : (statusText === 'connecting' ? 'muted' : 'bad');
        div.innerHTML = '<b>@' + s.username + '</b> ' +
          '<span class="' + statusClass + '">' + statusText + '</span>' +
          '<div class="muted">roomId: ' + (s.roomId || 'n/a') + '</div>' +
          '<div>chat=' + s.counters.chat + ' gifts=' + s.counters.gifts + ' viewerUpdates=' + s.counters.viewerEvents + ' giftCoins=' + (s.counters.giftCoins || 0) + '</div>' +
          '<div class="row" style="margin-top:8px"><button data-remove="' + s.username + '">Remove</button></div>';
        div.onclick = (e) => {
          if (e.target && e.target.dataset && e.target.dataset.remove) return;
          selected = s.username;
          renderDetails();
          render();
        };
        div.querySelector('button').onclick = async (e) => {
          e.stopPropagation();
          await fetch('/api/streams/' + encodeURIComponent(s.username), { method: 'DELETE' });
        };
        streamsEl.appendChild(div);
      }
      const combined = (state.combinedGiftsByType || [])
        .slice(0, 30)
        .map((g) => '<div class="muted">giftId=' + g.giftId + ' name="<b>' + g.giftName + '</b>" events=' + g.count + ' quantity=' + g.quantity + ' coins=' + (g.coins || 0) + '</div>')
        .join('');
      el('combinedGifts').innerHTML = combined || '<span class="muted">No gifts yet.</span>';
      renderDetails();
      renderTab();
      drawAnalytics();
    }

    function renderDetails() {
      const d = el('details');
      const s = state.streams.find(x => x.username === selected) || null;
      if (!s) {
        d.innerHTML = '<span class="muted">Select a stream.</span>';
        return;
      }
      const prevChatPanel = d.querySelector('[data-panel="chat"]');
      const prevGiftPanel = d.querySelector('[data-panel="gifts"]');
      const prevChatTop = prevChatPanel ? prevChatPanel.scrollTop : 0;
      const prevChatHeight = prevChatPanel ? prevChatPanel.scrollHeight : 0;
      const prevGiftTop = prevGiftPanel ? prevGiftPanel.scrollTop : 0;
      const prevGiftHeight = prevGiftPanel ? prevGiftPanel.scrollHeight : 0;

      const chatHtml = (s.recentChats || [])
        .slice(0, 30)
        .map((c) => {
          const src = c.avatarLocal || c.avatarRemote || '';
          const img = src ? '<img class="avatar" src="' + src + '" loading="lazy" />' : '<div class="avatar"></div>';
          return '<div class="chat-row">' + img + '<div class="muted">[' + c.ts.substring(11, 19) + '] <b>' + c.user + '</b>: ' + (c.text || '') + '</div></div>';
        })
        .join('');
      const giftHtml = (s.recentGifts || [])
        .slice(0, 15)
        .map((g) => '<div class="muted">[' + g.ts.substring(11, 19) + '] <b>' + g.user + '</b> -> ' + g.giftName + ' x' + g.repeatCount + '</div>')
        .join('');
      const giftTypeHtml = (s.giftsByType || [])
        .slice(0, 20)
        .map((g) => '<div class="muted">giftId=' + g.giftId + ' name="<b>' + g.giftName + '</b>" events=' + g.count + ' quantity=' + g.quantity + ' coins=' + (g.coins || 0) + '</div>')
        .join('');

      d.innerHTML =
        '<b>@' + s.username + '</b><br/>' +
        'status: <span class="' + ((s.status === 'connected') ? 'ok' : ((s.status === 'connecting') ? 'muted' : 'bad')) + '">' + (s.status || 'unknown') + '</span><br/>' +
        'roomId: ' + (s.roomId || 'n/a') + '<br/>' +
        'chat: ' + s.counters.chat + '<br/>' +
        'gifts: ' + s.counters.gifts + '<br/>' +
        'gift coins: ' + (s.counters.giftCoins || 0) + '<br/>' +
        'viewer updates: ' + s.counters.viewerEvents + '<br/><br/>' +
        '<div class="muted">Last gift: ' + (s.last.gift ? JSON.stringify(s.last.gift) : 'none') + '</div>' +
        '<div class="muted">Last chat: ' + (s.last.chat ? JSON.stringify(s.last.chat) : 'none') + '</div>' +
        '<div class="muted">Last viewer count: ' + (s.last.viewerCount ?? 'n/a') + '</div>' +
        '<div class="muted">Last error: ' + (s.last.error || 'none') + '</div>' +
        '<br/><b>Gift Type Breakdown</b><div style="max-height:180px;overflow:auto;background:#0f1735;padding:8px;border-radius:8px;">' + (giftTypeHtml || '<div class="muted">No gifts yet</div>') + '</div>' +
        '<br/><b>Live Chat</b><div data-panel="chat" style="max-height:260px;overflow:auto;background:#0f1735;padding:8px;border-radius:8px;">' + (chatHtml || '<div class="muted">No chat yet</div>') + '</div>' +
        '<br/><b>Recent Gifts</b><div data-panel="gifts" style="max-height:180px;overflow:auto;background:#0f1735;padding:8px;border-radius:8px;">' + (giftHtml || '<div class="muted">No gifts yet</div>') + '</div>';

      const nextChatPanel = d.querySelector('[data-panel="chat"]');
      if (nextChatPanel && prevChatPanel) {
        const chatDelta = nextChatPanel.scrollHeight - prevChatHeight;
        nextChatPanel.scrollTop = Math.max(0, prevChatTop + chatDelta);
      }

      const nextGiftPanel = d.querySelector('[data-panel="gifts"]');
      if (nextGiftPanel && prevGiftPanel) {
        const giftDelta = nextGiftPanel.scrollHeight - prevGiftHeight;
        nextGiftPanel.scrollTop = Math.max(0, prevGiftTop + giftDelta);
      }
    }

    el('addBtn').onclick = async () => {
      const username = el('username').value.trim();
      if (!username) return;
      await fetch('/api/streams', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ username })
      });
      el('username').value = '';
    };

    el('tabOverview').onclick = () => {
      activeTab = 'overview';
      renderTab();
    };

    el('tabAnalytics').onclick = () => {
      activeTab = 'analytics';
      renderTab();
      drawAnalytics();
    };

    function renderTab() {
      el('overviewView').style.display = activeTab === 'overview' ? 'block' : 'none';
      el('analyticsView').style.display = activeTab === 'analytics' ? 'block' : 'none';
    }

    function pushAnalyticsPoint() {
      const selectedStream = state.streams.find((s) => s.username === selected) || null;
      analyticsSeries.push({
        ts: Date.now(),
        totalsChat: state.totals.chat || 0,
        totalsGifts: state.totals.gifts || 0,
        totalsViewers: state.totals.viewerEvents || 0,
        selectedGifts: selectedStream ? selectedStream.counters.gifts || 0 : 0,
      });
      if (analyticsSeries.length > MAX_POINTS) analyticsSeries.shift();
    }

    function drawAnalytics() {
      const canvas = el('analyticsCanvas');
      if (!canvas) return;
      const ctx = canvas.getContext('2d');
      const width = canvas.width;
      const height = canvas.height;
      ctx.clearRect(0, 0, width, height);

      if (analyticsSeries.length < 2) {
        ctx.fillStyle = '#9eb0e6';
        ctx.font = '16px Segoe UI';
        ctx.fillText('Waiting for enough data points...', 20, 40);
        return;
      }

      const pad = { l: 50, r: 20, t: 20, b: 30 };
      const plotW = width - pad.l - pad.r;
      const plotH = height - pad.t - pad.b;
      const firstTs = analyticsSeries[0].ts;
      const lastTs = analyticsSeries[analyticsSeries.length - 1].ts;
      const spanTs = Math.max(1, lastTs - firstTs);

      const maxY = Math.max(
        1,
        ...analyticsSeries.map((p) => Math.max(p.totalsChat, p.totalsGifts, p.totalsViewers, p.selectedGifts))
      );

      ctx.strokeStyle = '#2d3b6d';
      ctx.lineWidth = 1;
      for (let i = 0; i <= 5; i++) {
        const y = pad.t + (plotH * i) / 5;
        ctx.beginPath();
        ctx.moveTo(pad.l, y);
        ctx.lineTo(width - pad.r, y);
        ctx.stroke();
      }

      function drawLine(getY, color) {
        ctx.strokeStyle = color;
        ctx.lineWidth = 2;
        ctx.beginPath();
        analyticsSeries.forEach((p, idx) => {
          const x = pad.l + ((p.ts - firstTs) / spanTs) * plotW;
          const y = pad.t + (1 - getY(p) / maxY) * plotH;
          if (idx === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
        });
        ctx.stroke();
      }

      drawLine((p) => p.totalsChat, '#6ea8fe');
      drawLine((p) => p.totalsGifts, '#5ce1a8');
      drawLine((p) => p.totalsViewers, '#ffb86b');
      drawLine((p) => p.selectedGifts, '#ff7b7b');

      ctx.fillStyle = '#9eb0e6';
      ctx.font = '12px Segoe UI';
      ctx.fillText('0', 24, pad.t + plotH + 4);
      ctx.fillText(String(maxY), 14, pad.t + 4);

      const legend = [
        'Blue: Total Chats',
        'Green: Total Gifts',
        'Orange: Total Viewer Updates',
        'Red: Selected Stream Gifts'
      ].join(' | ');
      el('analyticsLegend').textContent = legend;
    }

    const es = new EventSource('/events');
    es.addEventListener('snapshot', (e) => {
      state = JSON.parse(e.data);
      if (!selected && state.streams.length) selected = state.streams[0].username;
      pushAnalyticsPoint();
      render();
    });

    fetch('/api/snapshot').then(r => r.json()).then((data) => {
      state = data;
      pushAnalyticsPoint();
      render();
    });
  </script>
</body>
</html>`;

function json(res, status, payload) {
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(payload));
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url || '/', `http://${req.headers.host}`);

  if (req.method === 'GET' && url.pathname === '/') {
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
    res.end(html);
    return;
  }

  if (req.method === 'GET' && url.pathname === '/events') {
    res.writeHead(200, {
      'content-type': 'text/event-stream',
      'cache-control': 'no-cache',
      connection: 'keep-alive',
    });
    res.write(`event: snapshot\ndata: ${JSON.stringify(snapshot())}\n\n`);
    sseClients.add(res);
    req.on('close', () => sseClients.delete(res));
    return;
  }

  if (req.method === 'GET' && url.pathname === '/api/snapshot') {
    json(res, 200, snapshot());
    return;
  }

  if (req.method === 'GET' && url.pathname.startsWith('/avatars/')) {
    const fileName = decodeURIComponent(url.pathname.replace('/avatars/', ''));
    const safe = toSafeName(fileName);
    const fullPath = path.join(AVATAR_DIR, safe);
    if (!fullPath.startsWith(AVATAR_DIR) || !fs.existsSync(fullPath)) {
      json(res, 404, { error: 'avatar not found' });
      return;
    }
    const ext = path.extname(fullPath).toLowerCase();
    const type = ext === '.png' ? 'image/png'
      : ext === '.webp' ? 'image/webp'
      : ext === '.gif' ? 'image/gif'
      : 'image/jpeg';
    res.writeHead(200, { 'content-type': type, 'cache-control': 'public, max-age=3600' });
    fs.createReadStream(fullPath).pipe(res);
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/streams') {
    let body = '';
    req.on('data', (c) => {
      body += c;
    });
    req.on('end', async () => {
      try {
        const parsed = JSON.parse(body || '{}');
        if (!parsed.username) {
          json(res, 400, { error: 'username is required' });
          return;
        }
        await addStream(parsed.username);
        json(res, 200, { ok: true });
      } catch (err) {
        json(res, 500, { error: String(err?.message || err) });
      }
    });
    return;
  }

  if (req.method === 'DELETE' && url.pathname.startsWith('/api/streams/')) {
    const username = decodeURIComponent(url.pathname.replace('/api/streams/', ''));
    const ok = removeStream(username);
    json(res, ok ? 200 : 404, { ok });
    return;
  }

  json(res, 404, { error: 'not found' });
});

server.listen(PORT, () => {
  console.log(`Dashboard running at http://localhost:${PORT}`);
  if (!useAuth) {
    console.log('Auth cookies not set. Some streams may fail/unstable.');
  }
});

const bootUsernames = loadPersistedUsernames();
for (const username of bootUsernames) {
  addStream(username).catch((err) => {
    console.error(`Failed to auto-load @${username}:`, err?.message || err);
  });
}
