import crypto from 'crypto';
import fs from 'fs';
import http from 'http';
import https from 'https';
import path from 'path';
import { EventEmitter } from 'events';

const WEBHOOK_EVENTS = [
  'chat',
  'gift',
  'room_user',
  'stream_status',
  'error',
  'summary',
] as const;

export type WebhookEventType = (typeof WEBHOOK_EVENTS)[number];

export interface WebhookConfig {
  id: string;
  name: string;
  url: string;
  enabled: boolean;
  eventTypes: WebhookEventType[];
  streamFilter: string[];
  secret: string;
  headers: Record<string, string>;
  timeoutMs: number;
  maxRetries: number;
  createdAt: number;
  updatedAt: number;
}

export interface WebhookEnvelope {
  eventType: WebhookEventType;
  stream: string;
  ts: number;
  payload: Record<string, unknown>;
  deliveryId: string;
  attempt: number;
}

interface QueuedDelivery {
  webhookId: string;
  deliveryId: string;
  eventType: WebhookEventType;
  stream: string;
  payload: Record<string, unknown>;
  attempt: number;
  nextRunAt: number;
}

export interface WebhookMetrics {
  sent: number;
  failed: number;
  retried: number;
  dropped: number;
  dlq: number;
}

export interface DeliveryLogItem {
  deliveryId: string;
  webhookId: string;
  eventType: WebhookEventType;
  stream: string;
  attempt: number;
  status: 'success' | 'failed' | 'retry' | 'dropped' | 'dlq' | 'cooldown';
  code?: number;
  error?: string;
  ts: number;
}

export interface WebhookManagerOptions {
  storagePath?: string;
  maxConcurrency?: number;
  queueMax?: number;
  retryBaseMs?: number;
  retryMaxMs?: number;
  defaultTimeoutMs?: number;
  logMax?: number;
}

interface StoredWebhooks {
  version: 1;
  webhooks: WebhookConfig[];
}

const DEFAULTS = {
  maxConcurrency: Number(process.env.WEBHOOK_MAX_CONCURRENCY || 4),
  queueMax: Number(process.env.WEBHOOK_QUEUE_MAX || 1000),
  retryBaseMs: Number(process.env.WEBHOOK_RETRY_BASE_MS || 500),
  retryMaxMs: Number(process.env.WEBHOOK_RETRY_MAX_MS || 30_000),
  defaultTimeoutMs: Number(process.env.WEBHOOK_DEFAULT_TIMEOUT_MS || 5_000),
  logMax: Number(process.env.WEBHOOK_LOG_MAX || 500),
};

export class WebhookManager extends EventEmitter {
  private readonly storagePath: string;
  private readonly maxConcurrency: number;
  private readonly queueMax: number;
  private readonly retryBaseMs: number;
  private readonly retryMaxMs: number;
  private readonly defaultTimeoutMs: number;
  private readonly logMax: number;
  private readonly webhooks = new Map<string, WebhookConfig>();
  private readonly queue: QueuedDelivery[] = [];
  private readonly inflight = new Set<string>();
  private readonly logs: DeliveryLogItem[] = [];
  private readonly deadLetter: DeliveryLogItem[] = [];
  private readonly metrics: WebhookMetrics = {
    sent: 0,
    failed: 0,
    retried: 0,
    dropped: 0,
    dlq: 0,
  };
  private readonly cooldowns = new Map<string, { until: number; fails: number }>();
  private timer: NodeJS.Timeout | null = null;
  private housekeeping: NodeJS.Timeout | null = null;

  constructor(options: WebhookManagerOptions = {}) {
    super();
    this.storagePath = options.storagePath || path.resolve(process.cwd(), 'webhooks.json');
    this.maxConcurrency = options.maxConcurrency || DEFAULTS.maxConcurrency;
    this.queueMax = options.queueMax || DEFAULTS.queueMax;
    this.retryBaseMs = options.retryBaseMs || DEFAULTS.retryBaseMs;
    this.retryMaxMs = options.retryMaxMs || DEFAULTS.retryMaxMs;
    this.defaultTimeoutMs = options.defaultTimeoutMs || DEFAULTS.defaultTimeoutMs;
    this.logMax = options.logMax || DEFAULTS.logMax;
    this.load();
    this.housekeeping = setInterval(() => this.prune(), 30_000);
  }

  close(): void {
    if (this.timer) clearTimeout(this.timer);
    if (this.housekeeping) clearInterval(this.housekeeping);
  }

  list(): WebhookConfig[] {
    return [...this.webhooks.values()];
  }

  get(id: string): WebhookConfig | undefined {
    return this.webhooks.get(id);
  }

  getMetrics(): WebhookMetrics {
    return { ...this.metrics };
  }

  getLogs(): DeliveryLogItem[] {
    return [...this.logs];
  }

  getDeadLetter(): DeliveryLogItem[] {
    return [...this.deadLetter];
  }

  create(input: Partial<WebhookConfig>): WebhookConfig {
    const now = Date.now();
    const webhook: WebhookConfig = {
      id: crypto.randomUUID(),
      name: String(input.name || 'webhook'),
      url: validateWebhookUrl(String(input.url || '')),
      enabled: input.enabled ?? true,
      eventTypes: normalizeEventTypes(input.eventTypes || []),
      streamFilter: normalizeStreamFilter(input.streamFilter || []),
      secret: String(input.secret || ''),
      headers: normalizeHeaders(input.headers || {}),
      timeoutMs: normalizePositive(input.timeoutMs, this.defaultTimeoutMs),
      maxRetries: normalizeRetries(input.maxRetries),
      createdAt: now,
      updatedAt: now,
    };
    this.webhooks.set(webhook.id, webhook);
    this.save();
    return webhook;
  }

  update(id: string, input: Partial<WebhookConfig>): WebhookConfig {
    const current = this.webhooks.get(id);
    if (!current) throw new Error(`Webhook not found: ${id}`);
    const updated: WebhookConfig = {
      ...current,
      name: input.name !== undefined ? String(input.name) : current.name,
      url: input.url !== undefined ? validateWebhookUrl(String(input.url)) : current.url,
      enabled: input.enabled ?? current.enabled,
      eventTypes: input.eventTypes ? normalizeEventTypes(input.eventTypes) : current.eventTypes,
      streamFilter: input.streamFilter ? normalizeStreamFilter(input.streamFilter) : current.streamFilter,
      secret: input.secret !== undefined ? String(input.secret) : current.secret,
      headers: input.headers ? normalizeHeaders(input.headers) : current.headers,
      timeoutMs: input.timeoutMs !== undefined ? normalizePositive(input.timeoutMs, this.defaultTimeoutMs) : current.timeoutMs,
      maxRetries: input.maxRetries !== undefined ? normalizeRetries(input.maxRetries) : current.maxRetries,
      updatedAt: Date.now(),
    };
    this.webhooks.set(id, updated);
    this.save();
    return updated;
  }

  remove(id: string): boolean {
    const removed = this.webhooks.delete(id);
    if (removed) this.save();
    return removed;
  }

  async test(id: string): Promise<void> {
    const webhook = this.webhooks.get(id);
    if (!webhook) throw new Error(`Webhook not found: ${id}`);
    this.enqueue('summary', 'test-stream', { test: true, webhookId: id });
  }

  enqueue(
    eventType: WebhookEventType,
    stream: string,
    payload: Record<string, unknown>,
  ): void {
    const targets = [...this.webhooks.values()].filter((hook) => {
      if (!hook.enabled) return false;
      if (hook.eventTypes.length > 0 && !hook.eventTypes.includes(eventType)) return false;
      if (hook.streamFilter.length > 0 && !hook.streamFilter.includes(stream)) return false;
      return true;
    });

    for (const target of targets) {
      if (this.queue.length >= this.queueMax) {
        this.metrics.dropped++;
        this.pushLog({
          deliveryId: crypto.randomUUID(),
          webhookId: target.id,
          eventType,
          stream,
          attempt: 0,
          status: 'dropped',
          error: 'queue_max_reached',
          ts: Date.now(),
        });
        continue;
      }
      this.queue.push({
        webhookId: target.id,
        deliveryId: crypto.randomUUID(),
        eventType,
        stream,
        payload,
        attempt: 0,
        nextRunAt: Date.now(),
      });
    }
    this.kick();
  }

  private kick(): void {
    if (this.timer) return;
    this.timer = setTimeout(() => {
      this.timer = null;
      this.drain();
    }, 10);
  }

  private drain(): void {
    while (this.inflight.size < this.maxConcurrency) {
      const now = Date.now();
      const idx = this.queue.findIndex((item) => item.nextRunAt <= now);
      if (idx === -1) break;
      const [job] = this.queue.splice(idx, 1);
      const key = `${job.webhookId}:${job.deliveryId}:${job.attempt}`;
      this.inflight.add(key);
      this.deliver(job)
        .catch(() => undefined)
        .finally(() => {
          this.inflight.delete(key);
          this.kick();
        });
    }
    if (this.queue.some((q) => q.nextRunAt <= Date.now())) this.kick();
  }

  private async deliver(job: QueuedDelivery): Promise<void> {
    const webhook = this.webhooks.get(job.webhookId);
    if (!webhook || !webhook.enabled) return;
    const cooldown = this.cooldowns.get(webhook.id);
    if (cooldown && cooldown.until > Date.now()) {
      this.metrics.dropped++;
      this.pushLog({
        deliveryId: job.deliveryId,
        webhookId: webhook.id,
        eventType: job.eventType,
        stream: job.stream,
        attempt: job.attempt,
        status: 'cooldown',
        error: 'endpoint_cooldown',
        ts: Date.now(),
      });
      return;
    }

    const envelope: WebhookEnvelope = {
      eventType: job.eventType,
      stream: job.stream,
      ts: Date.now(),
      payload: job.payload,
      deliveryId: job.deliveryId,
      attempt: job.attempt,
    };
    const body = JSON.stringify(envelope);
    const timestamp = String(envelope.ts);
    const signature = signPayload(webhook.secret, timestamp, body);
    try {
      const response = await postJson(webhook.url, body, {
        'Content-Type': 'application/json',
        'X-Webhook-Signature': signature,
        'X-Webhook-Timestamp': timestamp,
        'X-Webhook-Id': webhook.id,
        ...webhook.headers,
      }, webhook.timeoutMs);
      if (response >= 200 && response < 300) {
        this.metrics.sent++;
        this.cooldowns.delete(webhook.id);
        this.pushLog({
          deliveryId: job.deliveryId,
          webhookId: webhook.id,
          eventType: job.eventType,
          stream: job.stream,
          attempt: job.attempt,
          status: 'success',
          code: response,
          ts: Date.now(),
        });
        return;
      }
      throw new Error(`status_${response}`);
    } catch (err) {
      this.metrics.failed++;
      const nextAttempt = job.attempt + 1;
      if (nextAttempt > webhook.maxRetries) {
        this.metrics.dlq++;
        const dlqItem: DeliveryLogItem = {
          deliveryId: job.deliveryId,
          webhookId: webhook.id,
          eventType: job.eventType,
          stream: job.stream,
          attempt: job.attempt,
          status: 'dlq',
          error: err instanceof Error ? err.message : String(err),
          ts: Date.now(),
        };
        this.pushLog(dlqItem);
        this.deadLetter.unshift(dlqItem);
        if (this.deadLetter.length > this.logMax) this.deadLetter.pop();
        this.bumpFailStreak(webhook.id);
        return;
      }
      this.metrics.retried++;
      const delay = nextBackoff(nextAttempt, this.retryBaseMs, this.retryMaxMs);
      this.pushLog({
        deliveryId: job.deliveryId,
        webhookId: webhook.id,
        eventType: job.eventType,
        stream: job.stream,
        attempt: nextAttempt,
        status: 'retry',
        error: err instanceof Error ? err.message : String(err),
        ts: Date.now(),
      });
      this.queue.push({
        ...job,
        attempt: nextAttempt,
        nextRunAt: Date.now() + delay,
      });
    }
  }

  private bumpFailStreak(webhookId: string): void {
    const current = this.cooldowns.get(webhookId) || { until: 0, fails: 0 };
    const fails = current.fails + 1;
    if (fails >= 3) {
      this.cooldowns.set(webhookId, { fails: 0, until: Date.now() + 30_000 });
      return;
    }
    this.cooldowns.set(webhookId, { fails, until: 0 });
  }

  private pushLog(item: DeliveryLogItem): void {
    this.logs.unshift(item);
    if (this.logs.length > this.logMax) this.logs.pop();
    this.emit('delivery', item);
  }

  private prune(): void {
    const cutoff = Date.now() - 24 * 60 * 60 * 1000;
    while (this.logs.length > 0 && this.logs[this.logs.length - 1].ts < cutoff) {
      this.logs.pop();
    }
    while (
      this.deadLetter.length > 0 &&
      this.deadLetter[this.deadLetter.length - 1].ts < cutoff
    ) {
      this.deadLetter.pop();
    }
  }

  private load(): void {
    if (!fs.existsSync(this.storagePath)) return;
    try {
      const raw = fs.readFileSync(this.storagePath, 'utf-8');
      const parsed = JSON.parse(raw) as StoredWebhooks;
      if (!parsed || !Array.isArray(parsed.webhooks)) return;
      for (const item of parsed.webhooks) {
        if (!item || typeof item !== 'object') continue;
        if (!item.id || !item.url) continue;
        try {
          const normalized: WebhookConfig = {
            ...item,
            url: validateWebhookUrl(String(item.url)),
            eventTypes: normalizeEventTypes(item.eventTypes || []),
            streamFilter: normalizeStreamFilter(item.streamFilter || []),
            headers: normalizeHeaders(item.headers || {}),
            timeoutMs: normalizePositive(item.timeoutMs, this.defaultTimeoutMs),
            maxRetries: normalizeRetries(item.maxRetries),
            enabled: Boolean(item.enabled),
            createdAt: Number(item.createdAt || Date.now()),
            updatedAt: Number(item.updatedAt || Date.now()),
          };
          this.webhooks.set(normalized.id, normalized);
        } catch {
          // ignore malformed rows
        }
      }
    } catch {
      // ignore malformed store
    }
  }

  private save(): void {
    const payload: StoredWebhooks = {
      version: 1,
      webhooks: [...this.webhooks.values()],
    };
    fs.writeFileSync(this.storagePath, JSON.stringify(payload, null, 2));
  }
}

function normalizePositive(value: unknown, fallback: number): number {
  const parsed = Number(value);
  if (!Number.isFinite(parsed) || parsed <= 0) return fallback;
  return Math.floor(parsed);
}

function normalizeRetries(value: unknown): number {
  const parsed = Number(value);
  if (!Number.isFinite(parsed) || parsed < 0) return 3;
  return Math.min(10, Math.floor(parsed));
}

function normalizeHeaders(value: Record<string, unknown>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(value || {})) {
    if (typeof k !== 'string') continue;
    out[k] = String(v);
  }
  return out;
}

function normalizeStreamFilter(value: unknown[]): string[] {
  return value.map((v) => String(v).replace(/^@/, '').trim()).filter(Boolean);
}

function normalizeEventTypes(value: unknown[]): WebhookEventType[] {
  if (!Array.isArray(value) || value.length === 0) return [];
  const accepted = new Set<WebhookEventType>();
  for (const raw of value) {
    const normalized = String(raw).trim().toLowerCase();
    if ((WEBHOOK_EVENTS as readonly string[]).includes(normalized)) {
      accepted.add(normalized as WebhookEventType);
    }
  }
  return [...accepted];
}

function validateWebhookUrl(raw: string): string {
  let parsed: URL;
  try {
    parsed = new URL(raw);
  } catch {
    throw new Error('Webhook URL must be a valid URL');
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new Error('Webhook URL must use http or https');
  }
  return parsed.toString();
}

function signPayload(secret: string, timestamp: string, body: string): string {
  if (!secret) return '';
  return crypto.createHmac('sha256', secret).update(`${timestamp}.${body}`).digest('hex');
}

function nextBackoff(attempt: number, baseMs: number, maxMs: number): number {
  const exp = Math.min(maxMs, baseMs * 2 ** Math.max(0, attempt - 1));
  const jitter = Math.floor(Math.random() * Math.max(25, exp * 0.2));
  return Math.min(maxMs, exp + jitter);
}

function postJson(
  rawUrl: string,
  body: string,
  headers: Record<string, string>,
  timeoutMs: number,
): Promise<number> {
  return new Promise<number>((resolve, reject) => {
    const url = new URL(rawUrl);
    const isHttps = url.protocol === 'https:';
    const transport = isHttps ? https : http;
    const req = transport.request(
      {
        method: 'POST',
        protocol: url.protocol,
        hostname: url.hostname,
        port: url.port,
        path: `${url.pathname}${url.search}`,
        timeout: timeoutMs,
        headers: {
          ...headers,
          'Content-Length': Buffer.byteLength(body).toString(),
        },
      },
      (res) => {
        const code = res.statusCode || 0;
        res.resume();
        resolve(code);
      },
    );
    req.on('timeout', () => req.destroy(new Error('timeout')));
    req.on('error', reject);
    req.write(body);
    req.end();
  });
}
