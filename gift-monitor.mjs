import { TikTokLiveConnection, WebcastEvent } from 'tiktok-live-connector';

const usernamesRaw = process.env.TIKTOK_USERNAMES || process.env.TIKTOK_USERNAME || '';
const usernames = usernamesRaw
  .split(',')
  .map((x) => x.trim())
  .filter(Boolean);

const sessionId = process.env.TIKTOK_SESSIONID;
const targetIdc = process.env.TIKTOK_TT_TARGET_IDC;
const autoStopMs = Number(process.env.TEST_DURATION_MS || 0);

if (usernames.length === 0) {
  console.error('Set TIKTOK_USERNAME or TIKTOK_USERNAMES (comma-separated).');
  process.exit(1);
}

const useAuth = Boolean(sessionId && targetIdc);

function pickFirstString(values) {
  for (const value of values) {
    if (typeof value === 'string' && value.trim().length > 0) return value;
  }
  return undefined;
}

function deepFindFirstStringByKey(obj, wantedKeys, maxDepth = 6, depth = 0, seen = new Set()) {
  if (!obj || depth > maxDepth || typeof obj !== 'object') return undefined;
  if (seen.has(obj)) return undefined;
  seen.add(obj);

  for (const [key, value] of Object.entries(obj)) {
    if (wantedKeys.includes(key) && typeof value === 'string' && value.trim().length > 0) {
      return value;
    }
  }
  for (const [, value] of Object.entries(obj)) {
    if (value && typeof value === 'object') {
      const found = deepFindFirstStringByKey(value, wantedKeys, maxDepth, depth + 1, seen);
      if (found) return found;
    }
  }
  return undefined;
}

function parseGift(data) {
  const sender = pickFirstString([
    data?.user?.uniqueId,
    data?.user?.displayId,
    data?.user?.nickname,
    data?.event?.user?.uniqueId,
    data?.event?.user?.displayId,
    data?.event?.user?.nickname,
    deepFindFirstStringByKey(data, ['uniqueId', 'displayId', 'nickname', 'secUid']),
  ]) ?? 'unknown_user';

  const giftName = pickFirstString([
    data?.giftName,
    data?.gift?.name,
    data?.event?.giftName,
    data?.event?.gift?.name,
    data?.extendedGiftInfo?.name,
    deepFindFirstStringByKey(data, ['giftName', 'name']),
  ]) ?? 'unknown';

  const giftId = data?.giftId ?? data?.event?.giftId ?? data?.gift?.id ?? 'unknown';
  const repeatCount = Number(data?.repeatCount ?? data?.event?.repeatCount ?? 1);
  const diamondCount = Number(data?.diamondCount ?? data?.event?.diamondCount ?? 0);

  return { sender, giftName, giftId, repeatCount, diamondCount };
}

function newStreamStats(username) {
  return {
    username,
    connected: false,
    roomId: '',
    giftEvents: 0,
    chatEvents: 0,
    viewerEvents: 0,
    giftsByType: new Map(),
    giftsBySender: new Map(),
  };
}

const streams = new Map(usernames.map((u) => [u, newStreamStats(u)]));
const connections = [];
const startedAt = Date.now();

function updateGiftStats(stats, gift) {
  stats.giftEvents += 1;

  const typeKey = `${gift.giftId}|${gift.giftName}`;
  const prevType = stats.giftsByType.get(typeKey) ?? {
    giftId: gift.giftId,
    giftName: gift.giftName,
    events: 0,
    quantity: 0,
    diamonds: 0,
  };
  prevType.events += 1;
  prevType.quantity += gift.repeatCount;
  prevType.diamonds += gift.diamondCount;
  stats.giftsByType.set(typeKey, prevType);

  const prevSender = stats.giftsBySender.get(gift.sender) ?? {
    sender: gift.sender,
    events: 0,
    quantity: 0,
  };
  prevSender.events += 1;
  prevSender.quantity += gift.repeatCount;
  stats.giftsBySender.set(gift.sender, prevSender);
}

function printSummaryAndExit() {
  const runtimeMs = Date.now() - startedAt;
  console.log('\n========== GIFT MONITOR SUMMARY ==========');
  console.log(`runtimeMs=${runtimeMs} streams=${usernames.length}`);

  for (const username of usernames) {
    const s = streams.get(username);
    if (!s) continue;
    console.log(`\n--- @${username} ---`);
    console.log(
      `connected=${s.connected} roomId=${s.roomId || 'n/a'} chatEvents=${s.chatEvents} viewerEvents=${s.viewerEvents} giftEvents=${s.giftEvents}`,
    );

    const giftTypes = [...s.giftsByType.values()].sort((a, b) => b.events - a.events);
    const topSenders = [...s.giftsBySender.values()].sort((a, b) => b.events - a.events).slice(0, 10);

    console.log('[Gift Types]');
    if (giftTypes.length === 0) {
      console.log('none');
    } else {
      for (const g of giftTypes) {
        console.log(
          `giftId=${g.giftId} name="${g.giftName}" events=${g.events} quantity=${g.quantity} diamonds=${g.diamonds}`,
        );
      }
    }

    console.log('[Top Senders]');
    if (topSenders.length === 0) {
      console.log('none');
    } else {
      for (const t of topSenders) {
        console.log(`sender="${t.sender}" events=${t.events} quantity=${t.quantity}`);
      }
    }
  }

  process.exit(0);
}

process.on('SIGINT', () => {
  console.log('\nStopping...');
  for (const c of connections) c.disconnect();
  printSummaryAndExit();
});

if (autoStopMs > 0) {
  setTimeout(() => {
    console.log(`\nAuto-stopping after ${autoStopMs}ms`);
    for (const c of connections) c.disconnect();
    printSummaryAndExit();
  }, autoStopMs);
}

for (const username of usernames) {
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

  connections.push(connection);

  connection.on(WebcastEvent.CONNECTED, (state) => {
    const s = streams.get(username);
    if (!s) return;
    s.connected = true;
    s.roomId = state.roomId;
    console.log(`Connected: @${username} roomId=${state.roomId}`);
  });

  connection.on(WebcastEvent.CHAT, () => {
    const s = streams.get(username);
    if (!s) return;
    s.chatEvents += 1;
  });

  connection.on(WebcastEvent.ROOM_USER, () => {
    const s = streams.get(username);
    if (!s) return;
    s.viewerEvents += 1;
  });

  connection.on(WebcastEvent.GIFT, (data) => {
    const s = streams.get(username);
    if (!s) return;
    const gift = parseGift(data);
    updateGiftStats(s, gift);
    console.log(`[@${username}] [GIFT] ${gift.sender} -> ${gift.giftName} (id=${gift.giftId}) x${gift.repeatCount}`);
  });

  connection.on(WebcastEvent.ERROR, (err) => {
    console.error(`[@${username}] [ERROR]`, err?.message || err);
  });

  connection.connect().catch((err) => {
    console.error(`[@${username}] Failed to connect:`, err?.message || err);
  });
}

