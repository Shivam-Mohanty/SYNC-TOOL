import * as React from "react";
import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import GraphCanvasPage from "@/app/page";
import { MockEventSource, MockWebSocket, installFetchMock } from "@/test/mocks";

vi.mock("next/navigation", () => ({
  useRouter: () => ({
    push: vi.fn(),
    replace: vi.fn(),
  }),
  usePathname: () => "/",
  useSearchParams: () => new URLSearchParams(),
}));

describe("R3: Interactive Knowledge Graph Canvas", () => {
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

  it("renders nodes/edges, filters/search, metadata sidebar, presence overlay, Queen, Blueprint, and live WS refresh", async () => {
    const user = userEvent.setup();
    let version = 4;
    let nodes = [
      {
        id: "stripe-webhook",
        node_type: "Component",
        name: "StripeWebhook",
        description: "Handles signed Stripe webhook events",
        mutation_version: 4,
      },
      {
        id: "use-idempotency-keys",
        node_type: "Decision",
        name: "Idempotency Keys",
        description: "Require idempotency keys on checkout mutations",
        mutation_version: 3,
      },
      {
        id: "pci-no-pan",
        node_type: "Constraint",
        name: "No Raw PAN Storage",
        description: "Never persist raw cardholder PANs",
        mutation_version: 2,
      },
    ];
    const edges = [
      {
        id: "e-1",
        source: "stripe-webhook",
        target: "use-idempotency-keys",
        edge_type: "DECIDED_IN",
        source_name: "StripeWebhook",
        target_name: "Idempotency Keys",
      },
    ];

    installFetchMock([
      {
        match: "/auth/me",
        handler: () => ({
          body: {
            user: {
              id: "u-self",
              github_id: 1,
              login: "bob",
              name: "Bob",
              avatar_url: "",
            },
            workspaces: [{ id: "ws-1", name: "Payments", role: "admin" }],
          },
        }),
      },
      {
        match: "/branches/main/graph",
        handler: () => ({
          body: {
            workspace_id: "ws-1",
            branch_id: "br-1",
            branch_name: "main",
            mutation_version: version,
            nodes,
            edges,
            commits: [
              {
                id: "c-4",
                transcript_id: "tx-4",
                mutation_version: version,
                nodes_written: 1,
                edges_written: 0,
                created_at: "2026-11-28T13:00:00Z",
              },
            ],
            pending_conflicts_count: 0,
            cache_status: { version },
          },
        }),
      },
      {
        match: "/branches/main/conflicts",
        handler: () => ({ body: { conflicts: [] } }),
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
                mutation_version: version,
                is_active: true,
              },
            ],
          },
        }),
      },
      {
        method: "POST",
        match: "/branches/main/queen",
        handler: () => ({
          body: {
            answer: "StripeWebhook enforces idempotency keys.",
            context: "Context snippet",
            conflicts: [],
            mutation_version: version,
            cache_hit: true,
          },
        }),
      },
      {
        match: "/branches/main/blueprint",
        handler: () => ({
          body: {
            markdown: "# Payments Blueprint\n- StripeWebhook",
            branch_name: "main",
            mutation_version: version,
          },
        }),
      },
    ]);

    render(<GraphCanvasPage />);

    // Verify nodes & filter counts
    expect(
      await screen.findByTestId("graph-node-stripe-webhook"),
    ).toBeInTheDocument();
    expect(screen.getByText("Components (1)")).toBeInTheDocument();
    expect(screen.getByText("Decisions (1)")).toBeInTheDocument();
    expect(screen.getByText("Constraints (1)")).toBeInTheDocument();
    expect(screen.getByText("Tasks (0)")).toBeInTheDocument();

    // Select node -> Metadata sidebar + outgoing edge (fireEvent avoids user-event v14 null event.view in d3-drag)
    fireEvent.click(screen.getByTestId("graph-node-stripe-webhook"));
    const details = screen.getByTestId("selected-node-details");
    expect(details).toHaveTextContent("StripeWebhook");
    expect(details).toHaveTextContent(
      "Handles signed Stripe webhook events",
    );
    expect(details).toHaveTextContent("DECIDED_IN");

    // Live presence cursor Alice @ StripeWebhook
    await waitFor(() => {
      expect(MockWebSocket.instances.length).toBeGreaterThan(0);
    });
    const ws = MockWebSocket.instances[0];
    act(() => {
      ws.simulateOpen();
      ws.simulateMessage({
        type: "CURSOR_MOVE",
        user_id: "u-alice",
        login: "alice",
        name: "Alice",
        avatar_url: "",
        x: 220,
        y: 140,
        focused_node_id: "stripe-webhook",
      });
    });

    expect(screen.getByTestId("presence-overlay")).toHaveTextContent(
      "Alice @ StripeWebhook",
    );

    // Search filter + empty-match state + Reset Filters
    const searchInput = screen.getByPlaceholderText("Search Nodes...");
    await user.type(searchInput, "PCI");
    await waitFor(() => {
      expect(
        screen.queryByTestId("graph-node-stripe-webhook"),
      ).not.toBeInTheDocument();
    });
    expect(screen.getByTestId("graph-node-pci-no-pan")).toBeInTheDocument();

    await user.clear(searchInput);
    await user.type(searchInput, "does-not-exist-xyz");
    expect(await screen.findByTestId("empty-filter-state")).toBeInTheDocument();

    await user.click(
      within(screen.getByTestId("empty-filter-state")).getByRole("button", {
        name: /reset filters/i,
      }),
    );
    expect(
      await screen.findByTestId("graph-node-stripe-webhook"),
    ).toBeInTheDocument();

    // Queen Agent Query
    await user.type(
      screen.getByPlaceholderText(/ask about architecture/i),
      "How do webhooks prevent duplicates?",
    );
    await user.click(screen.getByRole("button", { name: /ask queen/i }));
    expect(
      await screen.findByText("StripeWebhook enforces idempotency keys."),
    ).toBeInTheDocument();
    expect(screen.getByText("Cache Hit")).toBeInTheDocument();

    // Blueprint Drawer
    await user.click(screen.getByRole("button", { name: /export blueprint/i }));
    expect(
      await screen.findByText(/# Payments Blueprint/i),
    ).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: /close dialog/i }));

    // Live WS MUTATION_COMMITTED triggers graph refresh
    version = 5;
    nodes = [
      ...nodes,
      {
        id: "audit-log-task",
        node_type: "Task",
        name: "Audit Log Task",
        description: "Add webhook audit logging",
        mutation_version: 5,
      },
    ];
    act(() => {
      ws.simulateMessage({
        type: "MUTATION_COMMITTED",
        workspace_id: "ws-1",
        branch_id: "br-1",
        mutation_version: 5,
        nodes_written: 1,
        edges_written: 0,
        timestamp_ms: Date.now(),
      });
    });

    expect(
      await screen.findByTestId("graph-node-audit-log-task"),
    ).toBeInTheDocument();
    expect(screen.getByText("Tasks (1)")).toBeInTheDocument();
  });
});
