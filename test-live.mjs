import { TikTokLiveConnection, WebcastEvent } from 'tiktok-live-connector';

const username = process.env.TIKTOK_USERNAME;
const sessionId = process.env.TIKTOK_SESSIONID;
const targetIdc = process.env.TIKTOK_TT_TARGET_IDC;
const autoStopMs = Number(process.env.TEST_DURATION_MS || 0);

if (!username) {
  console.error('Set TIKTOK_USERNAME environment variable');
  process.exit(1);
}

const connection = new TikTokLiveConnection(username, {
  processInitialData: false,
  fetchRoomInfoOnConnect: true,
  authenticateWs: Boolean(sessionId && targetIdc),
  useMobile: Boolean(sessionId && targetIdc),
  session: sessionId && targetIdc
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

const counters = {
  chat: 0,
  gift: 0,
  viewers: 0,
};
const giftStats = new Map();
const senderStats = new Map();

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

  const entries = Object.entries(obj);
  for (const [key, value] of entries) {
    if (wantedKeys.includes(key) && typeof value === 'string' && value.trim().length > 0) {
      return value;
    }
  }

  for (const [, value] of entries) {
    if (value && typeof value === 'object') {
      const found = deepFindFirstStringByKey(value, wantedKeys, maxDepth, depth + 1, seen);
      if (found) return found;
    }
  }

  return undefined;
}

function parseChat(data) {
  const user = pickFirstString([
    data?.user?.uniqueId,
    data?.user?.displayId,
    data?.user?.nickname,
    data?.user?.unique_id,
    data?.event?.user?.uniqueId,
    data?.event?.user?.displayId,
    data?.event?.user?.nickname,
    data?.event?.user?.unique_id,
    deepFindFirstStringByKey(data, ['uniqueId', 'unique_id', 'secUid', 'sec_uid']),
  ]) ?? 'unknown_user';

  const comment = pickFirstString([
    data?.comment,
    data?.content,
    data?.event?.comment,
    data?.event?.content,
    deepFindFirstStringByKey(data, ['comment', 'content', 'text']),
  ]) ?? '[no comment field]';

  return { user, comment };
}

function parseGift(data) {
  const user = pickFirstString([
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
  ]);

  const giftId = data?.giftId ?? data?.event?.giftId ?? data?.gift?.id ?? 'unknown';
  const repeatCount = data?.repeatCount ?? data?.event?.repeatCount ?? 1;
  const diamondCount = data?.diamondCount ?? data?.event?.diamondCount;

  return { user, giftName, giftId, repeatCount, diamondCount };
}

connection.on(WebcastEvent.CONNECTED, (state) => {
  console.log(`Connected to roomId: ${state.roomId}`);
});

connection.on(WebcastEvent.CHAT, (data) => {
  counters.chat++;
  const { user, comment } = parseChat(data);
  console.log(`[CHAT] ${user}: ${comment}`);
});

connection.on(WebcastEvent.GIFT, (data) => {
  counters.gift++;
  const gift = parseGift(data);
  const giftLabel = gift.giftName ? `${gift.giftName} (id=${gift.giftId})` : `giftId=${gift.giftId}`;
  const diamonds = gift.diamondCount !== undefined ? ` diamonds=${gift.diamondCount}` : '';
  console.log(`[GIFT] ${gift.user} -> ${giftLabel} x${gift.repeatCount}${diamonds}`);

  const giftKey = `${gift.giftId}|${gift.giftName ?? 'unknown'}`;
  const prevGift = giftStats.get(giftKey) ?? {
    giftId: gift.giftId,
    giftName: gift.giftName ?? 'unknown',
    events: 0,
    quantity: 0,
    diamonds: 0,
  };
  prevGift.events += 1;
  prevGift.quantity += Number(gift.repeatCount || 1);
  prevGift.diamonds += Number(gift.diamondCount || 0);
  giftStats.set(giftKey, prevGift);

  const prevSender = senderStats.get(gift.user) ?? { sender: gift.user, events: 0, quantity: 0 };
  prevSender.events += 1;
  prevSender.quantity += Number(gift.repeatCount || 1);
  senderStats.set(gift.user, prevSender);
});

connection.on(WebcastEvent.ROOM_USER, (data) => {
  counters.viewers++;
  const viewerCount = data?.viewerCount ?? data?.total ?? 'unknown';
  console.log(`[VIEWERS] ${viewerCount}`);
});

connection.on(WebcastEvent.ERROR, (err) => {
  console.error('[ERROR]', err);
});

connection
  .connect()
  .then(() => {
    console.log(`Listening to @${username}. Press Ctrl+C to stop.`);
  })
  .catch((err) => {
    console.error('Failed to connect:', err);
    console.error('Detailed error dump:');
    console.dir(err, { depth: 8 });
    process.exit(1);
  });

if (autoStopMs > 0) {
  setTimeout(() => {
    const giftsSorted = [...giftStats.values()].sort((a, b) => b.events - a.events);
    const sendersSorted = [...senderStats.values()].sort((a, b) => b.events - a.events);
    console.log('[SUMMARY_GIFTS]');
    giftsSorted.forEach((g) => {
      console.log(
        `giftId=${g.giftId} name="${g.giftName}" events=${g.events} quantity=${g.quantity} diamonds=${g.diamonds}`,
      );
    });
    console.log('[SUMMARY_SENDERS_TOP10]');
    sendersSorted.slice(0, 10).forEach((s) => {
      console.log(`sender="${s.sender}" events=${s.events} quantity=${s.quantity}`);
    });
    console.log(
      `[SUMMARY] durationMs=${autoStopMs} chat=${counters.chat} gifts=${counters.gift} viewerEvents=${counters.viewers}`,
    );
    connection.disconnect();
    process.exit(0);
  }, autoStopMs);
}
