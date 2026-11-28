import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ApiError, api, getGatewayBaseUrl, getGatewayWsUrl } from "@/lib/api";
import { RealtimeClient, normalizeRealtimePayload } from "@/lib/ws";
import type { RealtimeConnectionMode, RealtimeServerEvent } from "@/lib/types";
import { MockEventSource, MockWebSocket, installFetchMock } from "@/test/mocks";

describe("api client & RealtimeClient", () => {
  const origWebSocket = globalThis.WebSocket;
  const origEventSource = globalThis.EventSource;
  const origEnv = { ...process.env };

  beforeEach(() => {
    MockWebSocket.reset();
    MockEventSource.reset();
    globalThis.WebSocket = MockWebSocket as unknown as typeof WebSocket;
    globalThis.EventSource = MockEventSource as unknown as typeof EventSource;
  });

  afterEach(() => {
    globalThis.WebSocket = origWebSocket;
    globalThis.EventSource = origEventSource;
    process.env = { ...origEnv };
  });

  it("supports NEXT_PUBLIC_GATEWAY_URL and NEXT_PUBLIC_API_URL fallback", () => {
    delete process.env.NEXT_PUBLIC_GATEWAY_URL;
    process.env.NEXT_PUBLIC_API_URL = "http://gateway.local:8080/";
    delete process.env.NEXT_PUBLIC_WS_URL;

    expect(getGatewayBaseUrl()).toBe("http://gateway.local:8080");
    expect(getGatewayWsUrl()).toBe("ws://gateway.local:8080");

    process.env.NEXT_PUBLIC_GATEWAY_URL = "https://sync.example.com/";
    expect(getGatewayBaseUrl()).toBe("https://sync.example.com");
    expect(getGatewayWsUrl()).toBe("wss://sync.example.com");
  });

  it("encodes slash branches in REST paths and keeps raw branch in POST /ingest body", async () => {
    const fetchSpy = installFetchMock([
      {
        match: "/branches/feat%2Fstripe-v3/graph",
        handler: () => ({
          body: {
            workspace_id: "ws-1",
            branch_id: "br-1",
            branch_name: "feat/stripe-v3",
            mutation_version: 2,
            nodes: [],
            edges: [],
            commits: [],
            pending_conflicts_count: 0,
            cache_status: { version: 2 },
          },
        }),
      },
      {
        method: "POST",
        match: "/api/workspaces/ws-1/ingest",
        handler: (_url, init) => {
          const parsed = JSON.parse(String(init?.body));
          expect(parsed.branch).toBe("feat/stripe-v3");
          return {
            status: 202,
            body: {
              accepted: true,
              transcript_id: "tx-1",
              branch_id: "br-1",
              idempotency_key: "idem-1",
              batches: 1,
              transcript_ids: ["tx-1"],
            },
          };
        },
      },
    ]);

    await api.fetchGraph("ws-1", "feat/stripe-v3");
    await api.ingestContent("ws-1", {
      branch: "feat/stripe-v3",
      content: "Stripe webhook note",
    });

    expect(fetchSpy).toHaveBeenCalledTimes(2);
    for (const call of fetchSpy.mock.calls) {
      expect(call[1]?.credentials).toBe("include");
    }
  });

  it("parses backend {error} envelope into ApiError", async () => {
    installFetchMock([
      {
        method: "POST",
        match: "/branches",
        handler: () => ({
          status: 409,
          body: { error: "branch already exists" },
        }),
      },
    ]);

    await expect(api.createBranch("ws-1", "main")).rejects.toEqual(
      expect.objectContaining<Partial<ApiError>>({
        name: "ApiError",
        status: 409,
        message: "branch already exists",
      }),
    );
  });

  it("normalizes both type (MUTATION_COMMITTED) and event (BRANCH_CACHE_INVALIDATED) plus PRESENCE_STATE peers", () => {
    const mutation = normalizeRealtimePayload({
      type: "MUTATION_COMMITTED",
      workspace_id: "ws-1",
      branch_id: "br-1",
      mutation_version: 5,
      nodes_written: 3,
      edges_written: 2,
      timestamp_ms: 1000,
    });
    expect(mutation?.type).toBe("MUTATION_COMMITTED");

    const invalidated = normalizeRealtimePayload({
      event: "BRANCH_CACHE_INVALIDATED",
      workspace_id: "ws-1",
      branch_id: "br-1",
      mutation_version: 5,
      timestamp: 1000,
    });
    expect(invalidated).toEqual({
      type: "BRANCH_CACHE_INVALIDATED",
      workspace_id: "ws-1",
      branch_id: "br-1",
      mutation_version: 5,
      timestamp: 1000,
    });

    const state = normalizeRealtimePayload({
      type: "PRESENCE_STATE",
      peers: [
        {
          user_id: "u-2",
          login: "alice",
          name: "Alice",
          avatar_url: "",
          x: 10,
          y: 20,
          focused_node_id: null,
        },
      ],
    });
    expect(state).toEqual(
      expect.objectContaining({
        type: "PRESENCE_STATE",
        users: [expect.objectContaining({ user_id: "u-2", login: "alice" })],
      }),
    );
  });

  it("throttles CURSOR_MOVE, sends PING keepalive, and falls back to SSE after 2 WS failures", () => {
    vi.useFakeTimers();
    const events: RealtimeServerEvent[] = [];
    const modes: RealtimeConnectionMode[] = [];

    const client = new RealtimeClient({
      workspaceId: "ws-1",
      branch: "feat/stripe-v3",
      pingIntervalMs: 1000,
      cursorThrottleMs: 50,
      maxWsFailuresBeforeSse: 2,
      onEvent: (ev) => events.push(ev),
      onModeChange: (m) => modes.push(m),
    });

    client.connect();
    expect(MockWebSocket.instances).toHaveLength(1);
    const ws1 = MockWebSocket.instances[0];
    expect(ws1.url).toContain(
      "/api/workspaces/ws-1/ws?branch=feat%2Fstripe-v3",
    );

    ws1.simulateOpen();
    expect(modes).toContain("ws");

    client.sendCursorMove(10, 20, "node-a");
    client.sendCursorMove(30, 40, "node-b");
    client.sendCursorMove(50, 60, "node-b");
    expect(ws1.sent).toHaveLength(1);
    expect(JSON.parse(ws1.sent[0])).toEqual({
      type: "CURSOR_MOVE",
      x: 10,
      y: 20,
      focused_node_id: "node-a",
    });

    vi.advanceTimersByTime(60);
    expect(ws1.sent).toHaveLength(2);
    expect(JSON.parse(ws1.sent[1])).toEqual({
      type: "CURSOR_MOVE",
      x: 50,
      y: 60,
      focused_node_id: "node-b",
    });

    vi.advanceTimersByTime(1000);
    expect(ws1.sent.some((f) => JSON.parse(f).type === "PING")).toBe(true);
    client.disconnect();

    // Test SSE fallback after 2 failed WS handshakes
    const fallbackModes: RealtimeConnectionMode[] = [];
    const fallbackClient = new RealtimeClient({
      workspaceId: "ws-1",
      branch: "feat/stripe-v3",
      maxWsFailuresBeforeSse: 2,
      onEvent: (ev) => events.push(ev),
      onModeChange: (m) => fallbackModes.push(m),
    });

    fallbackClient.connect();
    MockWebSocket.instances[1].simulateFailure();
    vi.advanceTimersByTime(600);
    expect(MockWebSocket.instances).toHaveLength(3);
    MockWebSocket.instances[2].simulateFailure();

    expect(MockEventSource.instances).toHaveLength(1);
    const sse = MockEventSource.instances[0];
    expect(sse.url).toContain(
      "/api/workspaces/ws-1/sse?branch=feat%2Fstripe-v3",
    );
    expect(sse.withCredentials).toBe(true);

    sse.simulateOpen();
    expect(fallbackModes).toContain("sse");

    sse.simulateMessage({
      event: "BRANCH_CACHE_INVALIDATED",
      workspace_id: "ws-1",
      branch_id: "br-1",
      mutation_version: 9,
      timestamp: 2000,
    });
    expect(events).toContainEqual(
      expect.objectContaining({
        type: "BRANCH_CACHE_INVALIDATED",
        mutation_version: 9,
      }),
    );

    fallbackClient.disconnect();
  });
});
