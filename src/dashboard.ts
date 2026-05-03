import express, { type Request, type Response } from 'express';
import path from 'path';
import { TikTokLive } from './client';
import type { DeliveryLogItem, WebhookConfig } from './webhooks';

const PORT = Number(process.env.PORT || 3000);
const MEMORY_PROFILE = (process.env.MEMORY_PROFILE || 'constrained') as 'constrained' | 'balanced';
const STREAMS = (process.env.STREAMS || '')
  .split(',')
  .map((s) => s.trim().replace(/^@/, ''))
  .filter(Boolean);

const app = express();
app.use(express.json({ limit: '512kb' }));

const state = {
  events: [] as Array<{ ts: number; stream: string; eventType: string; payload: Record<string, unknown> }>,
  deliveries: [] as DeliveryLogItem[],
  streamStatus: new Map<string, { connected: boolean; lastSeen: number; eventCount: number }>(),
};

const caps = MEMORY_PROFILE === 'balanced'
  ? { events: 5000, deliveries: 5000, ttlMs: 60 * 60 * 1000 }
  : { events: 1200, deliveries: 1200, ttlMs: 20 * 60 * 1000 };

const clients = new Set<express.Response>();
const liveClients = new Map<string, TikTokLive>();

function compactPush<T>(arr: T[], value: T, max: number): void {
  arr.unshift(value);
  if (arr.length > max) arr.length = max;
}

function sseSend(event: string, data: Record<string, unknown>): void {
  const payload = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  for (const res of clients) res.write(payload);
}

function sanitizeWebhookInput(body: Partial<WebhookConfig>): Partial<WebhookConfig> {
  return {
    name: body.name,
    url: body.url,
    enabled: body.enabled,
    eventTypes: body.eventTypes,
    streamFilter: body.streamFilter,
    secret: body.secret,
    headers: body.headers,
    timeoutMs: body.timeoutMs,
    maxRetries: body.maxRetries,
  };
}

function startStream(uniqueId: string): TikTokLive {
  const existing = liveClients.get(uniqueId);
  if (existing) return existing;
  const client = new TikTokLive(uniqueId, {
    memoryProfile: MEMORY_PROFILE,
    webhook: { logMax: caps.deliveries },
  });
  state.streamStatus.set(uniqueId, { connected: false, lastSeen: Date.now(), eventCount: 0 });

  client.on('connected', () => {
    const row = state.streamStatus.get(uniqueId);
    if (row) row.connected = true;
    sseSend('stream_status', { stream: uniqueId, connected: true, ts: Date.now() });
  });
  client.on('disconnected', () => {
    const row = state.streamStatus.get(uniqueId);
    if (row) row.connected = false;
    sseSend('stream_status', { stream: uniqueId, connected: false, ts: Date.now() });
  });

  const capture = (eventType: string) => (payload: Record<string, unknown>) => {
    const now = Date.now();
    compactPush(state.events, { ts: now, stream: uniqueId, eventType, payload }, caps.events);
    const row = state.streamStatus.get(uniqueId);
    if (row) {
      row.lastSeen = now;
      row.eventCount += 1;
    }
    sseSend('event', { ts: now, stream: uniqueId, eventType, payload });
  };

  client.on('chat', capture('chat'));
  client.on('gift', capture('gift'));
  client.on('roomUserSeq', capture('room_user'));
  client.on('summary', capture('summary'));
  client.on('error', capture('error'));
  client.webhooks.on('delivery', (item: DeliveryLogItem) => {
    compactPush(state.deliveries, item, caps.deliveries);
    sseSend('delivery', item as unknown as Record<string, unknown>);
  });

  client.connect().catch((err) => {
    sseSend('error', { stream: uniqueId, error: err instanceof Error ? err.message : String(err), ts: Date.now() });
  });
  liveClients.set(uniqueId, client);
  return client;
}

for (const stream of STREAMS) startStream(stream);

setInterval(() => {
  const cutoff = Date.now() - caps.ttlMs;
  state.events = state.events.filter((e) => e.ts >= cutoff);
  state.deliveries = state.deliveries.filter((d) => d.ts >= cutoff);
  for (const [stream, meta] of state.streamStatus.entries()) {
    if (!meta.connected && meta.lastSeen < cutoff) state.streamStatus.delete(stream);
  }
}, 30_000);

setInterval(() => {
  sseSend('heartbeat', {
    ts: Date.now(),
    streams: [...state.streamStatus.entries()].map(([stream, meta]) => ({
      stream,
      connected: meta.connected,
      eventCount: meta.eventCount,
      lastSeen: meta.lastSeen,
    })),
    recentEvents: state.events.slice(0, 50).map((e) => ({
      ts: e.ts,
      stream: e.stream,
      eventType: e.eventType,
    })),
    webhookDeliveries: state.deliveries.slice(0, 50),
  });
}, 15_000);

app.get('/api/events', (req: Request, res: Response) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();
  clients.add(res);
  res.write(`event: heartbeat\ndata: ${JSON.stringify({ ts: Date.now(), streams: [...state.streamStatus.keys()] })}\n\n`);
  req.on('close', () => {
    clients.delete(res);
  });
});

function manager() {
  const first = liveClients.values().next().value as TikTokLive | undefined;
  if (!first) throw new Error('No active stream client. Set STREAMS env or start a stream.');
  return first.webhooks;
}

function pathId(req: Request): string {
  const id = req.params.id;
  return Array.isArray(id) ? id[0] : id;
}

app.get('/api/webhooks', (_req: Request, res: Response) => {
  try {
    res.json(manager().list());
  } catch (err) {
    res.status(503).json({ error: err instanceof Error ? err.message : 'Unavailable' });
  }
});

app.post('/api/webhooks', (req: Request, res: Response) => {
  try {
    const webhook = manager().create(sanitizeWebhookInput(req.body));
    res.status(201).json(webhook);
  } catch (err) {
    res.status(400).json({ error: err instanceof Error ? err.message : 'Invalid webhook config' });
  }
});

app.get('/api/webhooks/:id', (req: Request, res: Response) => {
  try {
    const webhook = manager().get(pathId(req));
    if (!webhook) return res.status(404).json({ error: 'Webhook not found' });
    res.json(webhook);
  } catch (err) {
    res.status(400).json({ error: err instanceof Error ? err.message : 'Invalid request' });
  }
});

app.put('/api/webhooks/:id', (req: Request, res: Response) => {
  try {
    const updated = manager().update(pathId(req), sanitizeWebhookInput(req.body));
    res.json(updated);
  } catch (err) {
    const msg = err instanceof Error ? err.message : 'Invalid webhook config';
    res.status(msg.includes('not found') ? 404 : 400).json({ error: msg });
  }
});

app.delete('/api/webhooks/:id', (req: Request, res: Response) => {
  try {
    const ok = manager().remove(pathId(req));
    if (!ok) return res.status(404).json({ error: 'Webhook not found' });
    res.status(204).send();
  } catch (err) {
    res.status(400).json({ error: err instanceof Error ? err.message : 'Invalid request' });
  }
});

app.post('/api/webhooks/:id/test', async (req: Request, res: Response) => {
  try {
    await manager().test(pathId(req));
    res.status(202).json({ ok: true });
  } catch (err) {
    const msg = err instanceof Error ? err.message : 'Invalid request';
    res.status(msg.includes('not found') ? 404 : 400).json({ error: msg });
  }
});

app.get('/api/webhooks/deliveries', (_req: Request, res: Response) => {
  try {
    res.json({
      metrics: manager().getMetrics(),
      log: manager().getLogs(),
      dlq: manager().getDeadLetter(),
    });
  } catch (err) {
    res.status(503).json({ error: err instanceof Error ? err.message : 'Unavailable' });
  }
});

app.get('/api/state', (_req: Request, res: Response) => {
  res.json({
    memoryProfile: MEMORY_PROFILE,
    streams: [...state.streamStatus.entries()].map(([stream, meta]) => ({ stream, ...meta })),
    eventCount: state.events.length,
    deliveryCount: state.deliveries.length,
  });
});

app.use(express.static(path.resolve(process.cwd(), 'dashboard')));

app.listen(PORT, () => {
  // eslint-disable-next-line no-console
  console.log(`Dashboard listening on http://localhost:${PORT}`);
});
