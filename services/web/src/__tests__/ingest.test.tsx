import * as React from "react";
import { act, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import IngestPage from "@/app/ingest/page";
import { MockEventSource, MockWebSocket, installFetchMock } from "@/test/mocks";

vi.mock("next/navigation", () => ({
  useRouter: () => ({ push: vi.fn(), replace: vi.fn() }),
  usePathname: () => "/ingest",
  useSearchParams: () => new URLSearchParams(),
}));

describe("R4: Manual Ingestion Portal", () => {
  const origWebSocket = globalThis.WebSocket;
  const origEventSource = globalThis.EventSource;

  beforeEach(() => {
    MockWebSocket.reset();
    MockEventSource.reset();
    globalThis.WebSocket = MockWebSocket as unknown as typeof WebSocket;
    globalThis.EventSource = MockEventSource as unknown as typeof EventSource;
  });

  afterEach(() => {
    globalThis.WebSocket = origWebSocket;
    globalThis.EventSource = origEventSource;
  });

  it("submits raw RFC ingestion (202) and shows live WS MUTATION_COMMITTED completion", async () => {
    const user = userEvent.setup();
    let capturedBody: Record<string, unknown> | null = null;

    installFetchMock([
      {
        match: "/auth/me",
        handler: () => ({
          body: {
            user: {
              id: "u-contrib",
              github_id: 2,
              login: "dev",
              name: "Dev",
              avatar_url: "",
            },
            workspaces: [{ id: "ws-1", name: "Core", role: "contributor" }],
          },
        }),
      },
      {
        match: /\/api\/workspaces\/ws-1\/branches$/,
        handler: () => ({
          body: {
            branches: [
              {
                id: "br-1",
                workspace_id: "ws-1",
                name: "feat/rfc",
                mutation_version: 2,
                is_active: true,
              },
            ],
          },
        }),
      },
      {
        match: "/graph",
        handler: () => ({
          body: {
            workspace_id: "ws-1",
            branch_id: "br-1",
            branch_name: "feat/rfc",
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
        match: "/conflicts",
        handler: () => ({ body: { conflicts: [] } }),
      },
      {
        method: "POST",
        match: "/api/workspaces/ws-1/ingest",
        handler: (_url, init) => {
          capturedBody = JSON.parse(String(init?.body));
          return {
            status: 202,
            body: {
              accepted: true,
              transcript_id: "tx-ingest-99",
              branch_id: "br-1",
              idempotency_key: "idem-99",
              batches: 2,
              transcript_ids: ["tx-ingest-99", "tx-ingest-100"],
            },
          };
        },
      },
    ]);

    render(<IngestPage />);

    await screen.findByLabelText(/source type/i);
    await user.selectOptions(screen.getByLabelText(/source type/i), "rfc");
    await user.type(screen.getByLabelText(/title/i), "Auth V2 RFC");
    await user.type(
      screen.getByLabelText(/document \/ transcript content/i),
      "Use Ed25519 JWTs for gateway auth.",
    );

    await user.click(
      screen.getByRole("button", { name: /enqueue ingestion/i }),
    );

    expect(
      await screen.findByTestId("ingestion-status-card"),
    ).toHaveTextContent("tx-ingest-99");
    expect(screen.getByTestId("ingestion-status-card")).toHaveTextContent(
      "Queued (202 Accepted)",
    );
    expect(capturedBody).toEqual({
      branch: "feat/rfc",
      title: "Auth V2 RFC",
      source_type: "rfc",
      content: "Use Ed25519 JWTs for gateway auth.",
    });

    // Simulate WS MUTATION_COMMITTED completion
    await waitFor(() => {
      expect(MockWebSocket.instances.length).toBeGreaterThan(0);
    });
    const ws = MockWebSocket.instances[0];
    act(() => {
      ws.simulateOpen();
      ws.simulateMessage({
        type: "MUTATION_COMMITTED",
        workspace_id: "ws-1",
        branch_id: "br-1",
        mutation_version: 3,
        nodes_written: 2,
        edges_written: 1,
        timestamp_ms: Date.now() + 50,
      });
    });

    expect(
      await screen.findByText(/extraction committed/i),
    ).toBeInTheDocument();
    expect(screen.getByRole("status")).toHaveTextContent(
      /mutation committed at v3/i,
    );
  });

  it("supports structured turns mode and blocks viewer role", async () => {
    const user = userEvent.setup();

    installFetchMock([
      {
        match: "/auth/me",
        handler: () => ({
          body: {
            user: {
              id: "u-view",
              github_id: 3,
              login: "viewer",
              name: "Viewer",
              avatar_url: "",
            },
            workspaces: [{ id: "ws-1", name: "Core", role: "viewer" }],
          },
        }),
      },
      {
        match: /\/api\/workspaces\/ws-1\/branches$/,
        handler: () => ({
          body: {
            branches: [
              {
                id: "br-1",
                workspace_id: "ws-1",
                name: "main",
                mutation_version: 1,
                is_active: true,
              },
            ],
          },
        }),
      },
      {
        match: "/graph",
        handler: () => ({
          body: {
            workspace_id: "ws-1",
            branch_id: "br-1",
            branch_name: "main",
            mutation_version: 1,
            nodes: [],
            edges: [],
            commits: [],
            pending_conflicts_count: 0,
            cache_status: { version: 1 },
          },
        }),
      },
      {
        match: "/conflicts",
        handler: () => ({ body: { conflicts: [] } }),
      },
    ]);

    render(<IngestPage />);

    expect(await screen.findByRole("note")).toHaveTextContent(
      /contributor or admin role is required/i,
    );
    expect(
      screen.getByRole("button", { name: /enqueue ingestion/i }),
    ).toBeDisabled();

    // Structured turns tab is still inspectable
    await user.click(screen.getByRole("tab", { name: /structured turns/i }));
    expect(screen.getByLabelText(/turn 1 role/i)).toBeDisabled();
  });
});
