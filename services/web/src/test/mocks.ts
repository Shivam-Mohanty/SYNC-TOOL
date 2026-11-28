import { vi } from "vitest";

export type MockFetchHandler = (
  url: string,
  init?: RequestInit,
) => Response | Promise<Response> | { status?: number; body: unknown };

export function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

export function installFetchMock(
  routes: Array<{
    method?: string;
    match: string | RegExp;
    handler: MockFetchHandler;
  }>,
) {
  const spy = vi
    .spyOn(globalThis, "fetch")
    .mockImplementation(async (input, init) => {
      const url = typeof input === "string" ? input : input.toString();
      const method = (init?.method ?? "GET").toUpperCase();

      for (const route of routes) {
        if (route.method && route.method.toUpperCase() !== method) continue;
        const matched =
          typeof route.match === "string"
            ? url.includes(route.match)
            : route.match.test(url);
        if (!matched) continue;

        const out = await route.handler(url, init);
        if (out instanceof Response) return out;
        return jsonResponse(out.body, out.status ?? 200);
      }

      return jsonResponse({ error: `Unhandled mock route: ${method} ${url}` }, 404);
    });

  return spy;
}

export class MockWebSocket {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSING = 2;
  static readonly CLOSED = 3;
  static instances: MockWebSocket[] = [];

  readonly url: string;
  readyState = MockWebSocket.CONNECTING;
  sent: string[] = [];
  onopen: ((ev: Event) => void) | null = null;
  onmessage: ((ev: MessageEvent) => void) | null = null;
  onerror: ((ev: Event) => void) | null = null;
  onclose: ((ev: CloseEvent) => void) | null = null;

  constructor(url: string) {
    this.url = url;
    MockWebSocket.instances.push(this);
  }

  send(data: string): void {
    this.sent.push(data);
  }

  close(): void {
    this.readyState = MockWebSocket.CLOSED;
    this.onclose?.(new Event("close") as CloseEvent);
  }

  simulateOpen(): void {
    this.readyState = MockWebSocket.OPEN;
    this.onopen?.(new Event("open"));
  }

  simulateMessage(payload: unknown): void {
    const data =
      typeof payload === "string" ? payload : JSON.stringify(payload);
    this.onmessage?.(new MessageEvent("message", { data }));
  }

  simulateFailure(): void {
    this.readyState = MockWebSocket.CLOSED;
    this.onerror?.(new Event("error"));
    this.onclose?.(new Event("close") as CloseEvent);
  }

  static reset(): void {
    MockWebSocket.instances = [];
  }
}

export class MockEventSource {
  static instances: MockEventSource[] = [];

  readonly url: string;
  readonly withCredentials: boolean;
  readyState = 0;
  onopen: ((ev: Event) => void) | null = null;
  onmessage: ((ev: MessageEvent) => void) | null = null;
  onerror: ((ev: Event) => void) | null = null;
  private listeners = new Map<string, Array<(ev: Event) => void>>();

  constructor(url: string, init?: EventSourceInit) {
    this.url = url;
    this.withCredentials = Boolean(init?.withCredentials);
    MockEventSource.instances.push(this);
  }

  addEventListener(type: string, listener: (ev: Event) => void): void {
    const list = this.listeners.get(type) ?? [];
    list.push(listener);
    this.listeners.set(type, list);
  }

  close(): void {
    this.readyState = 2;
  }

  simulateOpen(): void {
    this.readyState = 1;
    this.onopen?.(new Event("open"));
  }

  simulateMessage(payload: unknown, eventName?: string): void {
    const data =
      typeof payload === "string" ? payload : JSON.stringify(payload);
    const ev = new MessageEvent(eventName ?? "message", { data });
    if (eventName) {
      for (const fn of this.listeners.get(eventName) ?? []) {
        fn(ev);
      }
    } else {
      this.onmessage?.(ev);
    }
  }

  static reset(): void {
    MockEventSource.instances = [];
  }
}
