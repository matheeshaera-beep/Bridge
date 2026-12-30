import { DurableObject } from "cloudflare:workers";
import { FcmEnv, sendFcmWake } from "./fcm";

export interface Env extends FcmEnv {
  DEVICE_RELAY: DurableObjectNamespace<DeviceRelay>;
  RELAY_SECRET: string;
}

interface HttpRequestFrame {
  type: "http_request";
  id: string;
  method: string;
  path: string;
  headers: Array<[string, string]>;
  body_b64: string;
}

interface HttpResponseFrame {
  type: "http_response";
  id: string;
  status: number;
  headers: Array<[string, string]>;
  body_b64: string;
}

interface HttpResponseStartFrame {
  type: "http_response_start";
  id: string;
  status: number;
  headers: Array<[string, string]>;
}

interface HttpResponseChunkFrame {
  type: "http_response_chunk";
  id: string;
  chunk_b64: string;
}

interface HttpResponseEndFrame {
  type: "http_response_end";
  id: string;
}

type InboundPhoneFrame =
  | HttpResponseFrame
  | HttpResponseStartFrame
  | HttpResponseChunkFrame
  | HttpResponseEndFrame
  | { type: "pong" }
  | { type: "sleep" };

interface PendingHttpCall {
  resolve: (response: Response) => void;
  reject: (error: Error) => void;
  timer: ReturnType<typeof setTimeout>;
  streamController?: ReadableStreamDefaultController<Uint8Array>;
}

interface WaitingWake {
  resolve: (ws: WebSocket) => void;
  reject: (error: Error) => void;
  timer: ReturnType<typeof setTimeout>;
}

const WAKE_TIMEOUT_MS = 25_000;
const WAKE_RETRY_MS = 10_000;
const REQUEST_TIMEOUT_MS = 55_000;
const WAKE_DEDUP_MS = 8_000;
const STORAGE_FCM_TOKEN_KEY = "fcm_token";

function bytesToBase64(bytes: Uint8Array): string {
  let binary = "";
  const chunk = 0x8000;
  for (let i = 0; i < bytes.length; i += chunk) {
    binary += String.fromCharCode(...bytes.subarray(i, i + chunk));
  }
  return btoa(binary);
}

function base64ToBytes(b64: string): Uint8Array {
  if (!b64) return new Uint8Array(0);
  const binary = atob(b64);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) {
    bytes[i] = binary.charCodeAt(i);
  }
  return bytes;
}

function timingSafeEqual(a: string, b: string): boolean {
  const enc = new TextEncoder();
  const ab = enc.encode(a);
  const bb = enc.encode(b);
  if (ab.length !== bb.length) return false;
  let diff = 0;
  for (let i = 0; i < ab.length; i++) {
    diff |= ab[i] ^ bb[i];
  }
  return diff === 0;
}

function isAuthorized(request: Request, secret: string): boolean {
  if (!secret) return false;
  const auth = request.headers.get("authorization") ?? "";
  if (!auth.startsWith("Bearer ")) return false;
  return timingSafeEqual(auth.slice(7).trim(), secret);
}

export class DeviceRelay extends DurableObject<Env> {
  private phoneSocket: WebSocket | null = null;
  private pendingCalls = new Map<string, PendingHttpCall>();
  private wakeWaiters: WaitingWake[] = [];
  private lastWakePushAtMs = 0;

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname === "/_relay/health") {
      const token = await this.ctx.storage.get<string>(STORAGE_FCM_TOKEN_KEY);
      return Response.json({
        ok: true,
        connected: this.phoneSocket !== null,
        fcm_registered: Boolean(token),
      });
    }

    if (url.pathname === "/_relay/register" && request.method === "POST") {
      if (!isAuthorized(request, this.env.RELAY_SECRET)) {
        return new Response("Unauthorized", { status: 401 });
      }
      const body = (await request.json().catch(() => null)) as { fcm_token?: string } | null;
      const fcmToken = body?.fcm_token?.trim() ?? "";
      if (!fcmToken || fcmToken.length > 4096) {
        return Response.json({ error: "invalid_fcm_token" }, { status: 400 });
      }
      await this.ctx.storage.put(STORAGE_FCM_TOKEN_KEY, fcmToken);
      return Response.json({ ok: true });
    }

    if (url.pathname === "/_relay/connect") {
      if (!isAuthorized(request, this.env.RELAY_SECRET)) {
        return new Response("Unauthorized", { status: 401 });
      }
      if ((request.headers.get("upgrade") ?? "").toLowerCase() !== "websocket") {
        return new Response("Expected WebSocket upgrade", { status: 426 });
      }
      return this.handlePhoneConnect();
    }

    return this.handleClientHttpRequest(request);
  }

  private handlePhoneConnect(): Response {
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    server.accept();

    if (this.phoneSocket) {
      try {
        this.phoneSocket.close(1000, "replaced");
      } catch {
        // Ignore close errors on stale socket.
      }
    }
    this.phoneSocket = server;

    server.addEventListener("message", (event) => {
      if (typeof event.data === "string") {
        this.handlePhoneFrame(event.data);
      }
    });

    const cleanup = () => {
      if (this.phoneSocket === server) {
        this.phoneSocket = null;
        this.failAllPending("Phone disconnected");
      }
    };
    server.addEventListener("close", cleanup);
    server.addEventListener("error", cleanup);

    // Flush any HTTP requests that were waiting for the phone to wake up.
    const waiters = this.wakeWaiters.splice(0, this.wakeWaiters.length);
    for (const waiter of waiters) {
      clearTimeout(waiter.timer);
      waiter.resolve(server);
    }

    return new Response(null, { status: 101, webSocket: client });
  }

  private async ensurePhoneConnected(): Promise<WebSocket> {
    if (this.phoneSocket && this.phoneSocket.readyState === WebSocket.OPEN) {
      return this.phoneSocket;
    }

    const fcmToken = await this.ctx.storage.get<string>(STORAGE_FCM_TOKEN_KEY);
    if (!fcmToken) {
      throw new Error("NO_FCM_TOKEN");
    }

    const now = Date.now();
    if (now - this.lastWakePushAtMs >= WAKE_DEDUP_MS) {
      this.lastWakePushAtMs = now;
      await sendFcmWake(this.env, fcmToken, crypto.randomUUID());
    }

    return new Promise<WebSocket>((resolve, reject) => {
      const retryTimer = setTimeout(() => {
        if (!this.phoneSocket) {
          this.lastWakePushAtMs = Date.now();
          sendFcmWake(this.env, fcmToken, crypto.randomUUID()).catch(() => {});
        }
      }, WAKE_RETRY_MS);

      const timeoutTimer = setTimeout(() => {
        clearTimeout(retryTimer);
        const idx = this.wakeWaiters.indexOf(waiter);
        if (idx >= 0) this.wakeWaiters.splice(idx, 1);
        reject(new Error("WAKE_TIMEOUT"));
      }, WAKE_TIMEOUT_MS);

      const waiter: WaitingWake = {
        resolve: (ws) => {
          clearTimeout(retryTimer);
          resolve(ws);
        },
        reject: (err) => {
          clearTimeout(retryTimer);
          reject(err);
        },
        timer: timeoutTimer,
      };
      this.wakeWaiters.push(waiter);
    });
  }

  private async handleClientHttpRequest(request: Request): Promise<Response> {
    let ws: WebSocket;
    try {
      ws = await this.ensurePhoneConnected();
    } catch (err) {
      const code = err instanceof Error ? err.message : "WAKE_FAILED";
      if (code === "NO_FCM_TOKEN") {
        return new Response("Phone is not registered for wake-on-push", { status: 503 });
      }
      if (code === "WAKE_TIMEOUT") {
        return new Response("Timed out waiting for phone to wake up", { status: 504 });
      }
      return new Response(`Wake failed: ${code}`, { status: 502 });
    }

    const url = new URL(request.url);
    const id = crypto.randomUUID();
    const headers: Array<[string, string]> = [];
    request.headers.forEach((value, key) => {
      headers.push([key, value]);
    });
    const bodyBytes = new Uint8Array(await request.arrayBuffer());

    const frame: HttpRequestFrame = {
      type: "http_request",
      id,
      method: request.method,
      path: `${url.pathname}${url.search}`,
      headers,
      body_b64: bytesToBase64(bodyBytes),
    };

    return new Promise<Response>((resolve, reject) => {
      const timer = setTimeout(() => {
        const pending = this.pendingCalls.get(id);
        this.pendingCalls.delete(id);
        if (pending?.streamController) {
          try {
            pending.streamController.close();
          } catch {
            // Ignore already-closed stream.
          }
        } else {
          resolve(new Response("Phone request timed out", { status: 504 }));
        }
      }, REQUEST_TIMEOUT_MS);

      this.pendingCalls.set(id, { resolve, reject, timer });

      try {
        ws.send(JSON.stringify(frame));
      } catch {
        clearTimeout(timer);
        this.pendingCalls.delete(id);
        resolve(new Response("Failed to send request to phone", { status: 502 }));
      }
    });
  }

  private handlePhoneFrame(raw: string): void {
    let frame: InboundPhoneFrame;
    try {
      frame = JSON.parse(raw) as InboundPhoneFrame;
    } catch {
      return;
    }

    if (frame.type === "sleep") {
      if (this.phoneSocket) {
        try {
          this.phoneSocket.close(1000, "idle_sleep");
        } catch {
          // Ignore.
        }
        this.phoneSocket = null;
      }
      return;
    }

    if (frame.type === "pong") {
      return;
    }

    const pending = this.pendingCalls.get(frame.id);
    if (!pending) return;

    if (frame.type === "http_response") {
      clearTimeout(pending.timer);
      this.pendingCalls.delete(frame.id);
      const headers = new Headers();
      for (const [k, v] of frame.headers) {
        headers.append(k, v);
      }
      pending.resolve(
        new Response(base64ToBytes(frame.body_b64), {
          status: frame.status,
          headers,
        }),
      );
      return;
    }

    if (frame.type === "http_response_start") {
      const headers = new Headers();
      for (const [k, v] of frame.headers) {
        headers.append(k, v);
      }
      const stream = new ReadableStream<Uint8Array>({
        start: (controller) => {
          pending.streamController = controller;
        },
      });
      pending.resolve(new Response(stream, { status: frame.status, headers }));
      return;
    }

    if (frame.type === "http_response_chunk") {
      if (pending.streamController) {
        pending.streamController.enqueue(base64ToBytes(frame.chunk_b64));
      }
      return;
    }

    if (frame.type === "http_response_end") {
      clearTimeout(pending.timer);
      this.pendingCalls.delete(frame.id);
      if (pending.streamController) {
        try {
          pending.streamController.close();
        } catch {
          // Ignore.
        }
      }
    }
  }

  private failAllPending(reason: string): void {
    for (const [id, pending] of this.pendingCalls.entries()) {
      clearTimeout(pending.timer);
      if (pending.streamController) {
        try {
          pending.streamController.error(new Error(reason));
        } catch {
          // Ignore.
        }
      } else {
        pending.resolve(new Response(reason, { status: 502 }));
      }
      this.pendingCalls.delete(id);
    }
  }
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const id = env.DEVICE_RELAY.idFromName("primary");
    const stub = env.DEVICE_RELAY.get(id);
    return stub.fetch(request);
  },
};
