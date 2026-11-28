import * as React from "react";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import ConflictsPage from "@/app/conflicts/page";
import IngestPage from "@/app/ingest/page";
import SettingsPage from "@/app/settings/page";
import { ConflictDiffViewer } from "@/components/conflicts/ConflictDiffViewer";
import { PresenceOverlay } from "@/components/graph/PresenceOverlay";
import { AppShell } from "@/components/layout/AppShell";
import type { ConflictItem, GraphNodeData } from "@/lib/types";
import { normalizeRealtimePayload } from "@/lib/ws";
import { useAuthStore } from "@/stores/auth-store";
import {
  DEFAULT_NODE_TYPE_FILTERS,
  filterGraphData,
  useGraphStore,
} from "@/stores/graph-store";
import { usePresenceStore } from "@/stores/presence-store";
import { useWorkspaceStore } from "@/stores/workspace-store";
import { MockEventSource, MockWebSocket, installFetchMock } from "@/test/mocks";

const replaceMock = vi.fn();
let currentPathname = "/";

vi.mock("next/navigation", () => ({
  useRouter: () => ({
    push: vi.fn(),
    replace: replaceMock,
  }),
  usePathname: () => currentPathname,
  useSearchParams: () => new URLSearchParams(),
}));

describe("M4 Iteration 2 Edge-Case Hardening Regressions", () => {
  const origWebSocket = globalThis.WebSocket;
  const origEventSource = globalThis.EventSource;

  beforeEach(() => {
    replaceMock.mockReset();
    currentPathname = "/";
    MockWebSocket.reset();
    MockEventSource.reset();
    globalThis.WebSocket = MockWebSocket as unknown as typeof WebSocket;
    globalThis.EventSource = MockEventSource as unknown as typeof EventSource;
  });

  afterEach(() => {
    globalThis.WebSocket = origWebSocket;
    globalThis.EventSource = origEventSource;
  });

  it("1. avoids spurious second GET /auth/me when a protected API returns 401", async () => {
    currentPathname = "/conflicts";
    let authMeCalls = 0;

    installFetchMock([
      {
        match: "/auth/me",
        handler: () => {
          authMeCalls += 1;
          return {
            body: {
              user: {
                id: "u-1",
                github_id: 1,
                login: "alice",
                name: "Alice",
                avatar_url: "",
              },
              workspaces: [{ id: "ws-1", name: "Core", role: "admin" }],
            },
          };
        },
      },
      {
        match: /\/api\/workspaces\/ws-1\/branches$/,
        handler: () => ({ status: 401, body: { error: "session expired" } }),
      },
    ]);

    render(
      <AppShell>
        <div>Protected View</div>
      </AppShell>,
    );

    await waitFor(() => {
      expect(replaceMock).toHaveBeenCalledWith(
        "/login?redirect=%2Fconflicts",
      );
    });

    expect(useAuthStore.getState().status).toBe("unauthenticated");
    expect(authMeCalls).toBe(1);
  });

  it("2a. resets mintedToken banner, BYOK state, and branch selection when switching workspaces on /settings", async () => {
    const user = userEvent.setup();
    currentPathname = "/settings";

    installFetchMock([
      {
        match: "/auth/me",
        handler: () => ({
          body: {
            user: {
              id: "u-admin",
              github_id: 1,
              login: "alice",
              name: "Alice",
              avatar_url: "",
            },
            workspaces: [
              { id: "ws-1", name: "Workspace One", role: "admin" },
              { id: "ws-2", name: "Workspace Two", role: "admin" },
            ],
          },
        }),
      },
      {
        match: /\/api\/workspaces\/ws-1\/branches$/,
        handler: () => ({
          body: {
            branches: [
              {
                id: "br-1-main",
                workspace_id: "ws-1",
                name: "main",
                mutation_version: 1,
                is_active: true,
              },
              {
                id: "br-1-feat",
                workspace_id: "ws-1",
                name: "feat/foo",
                mutation_version: 2,
                is_active: true,
              },
            ],
          },
        }),
      },
      {
        match: /\/api\/workspaces\/ws-2\/branches$/,
        handler: () => ({
          body: {
            branches: [
              {
                id: "br-2-main",
                workspace_id: "ws-2",
                name: "main",
                mutation_version: 1,
                is_active: true,
              },
              {
                id: "br-2-feat",
                workspace_id: "ws-2",
                name: "feat/foo",
                mutation_version: 4,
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
            branch_id: "br-1-main",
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
      {
        method: "GET",
        match: "/byok",
        handler: () => ({ body: { keys: [] } }),
      },
      {
        method: "GET",
        match: "/tokens",
        handler: () => ({ body: { tokens: [] } }),
      },
      {
        method: "POST",
        match: "/api/workspaces/ws-1/tokens",
        handler: (_url, init) => {
          const body = JSON.parse(String(init?.body));
          return {
            status: 201,
            body: {
              token: "ed25519.ws1.once.secret",
              jti: "jti-ws1",
              name: body.name,
              expires_at: "2026-12-28T00:00:00Z",
            },
          };
        },
      },
    ]);

    render(<SettingsPage />);

    // Select feat/foo on ws-1
    await user.selectOptions(
      await screen.findByLabelText("Branch"),
      "feat/foo",
    );
    expect(useWorkspaceStore.getState().activeBranchName).toBe("feat/foo");

    // Mint token in ws-1
    await user.type(await screen.findByLabelText(/token name/i), "ws1-ci");
    await user.click(screen.getByRole("button", { name: /mint token/i }));
    expect(
      await screen.findByTestId("minted-token-banner"),
    ).toHaveTextContent("ed25519.ws1.once.secret");

    // Switch to ws-2 -> minted-token-banner must clear and branch must reset to main
    await user.selectOptions(screen.getByLabelText("Workspace"), "ws-2");

    await waitFor(() => {
      expect(
        screen.queryByTestId("minted-token-banner"),
      ).not.toBeInTheDocument();
    });
    expect(document.body.textContent).not.toContain("ed25519.ws1.once.secret");
    await waitFor(() => {
      expect(useWorkspaceStore.getState().activeWorkspaceId).toBe("ws-2");
      expect(useWorkspaceStore.getState().activeBranchName).toBe("main");
    });
  });

  it("2b. resets ingestion form and receipt when switching workspaces on /ingest", async () => {
    const user = userEvent.setup();
    currentPathname = "/ingest";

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
            workspaces: [
              { id: "ws-1", name: "Workspace One", role: "contributor" },
              { id: "ws-2", name: "Workspace Two", role: "contributor" },
            ],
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
        match: /\/api\/workspaces\/ws-2\/branches$/,
        handler: () => ({
          body: {
            branches: [
              {
                id: "br-2",
                workspace_id: "ws-2",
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
      {
        method: "POST",
        match: "/api/workspaces/ws-1/ingest",
        handler: () => ({
          status: 202,
          body: {
            accepted: true,
            transcript_id: "tx-ws1-receipt",
            branch_id: "br-1",
            idempotency_key: "idem-ws1",
            batches: 1,
            transcript_ids: ["tx-ws1-receipt"],
          },
        }),
      },
    ]);

    render(<IngestPage />);

    const titleInput = await screen.findByLabelText(/title/i);
    await user.type(titleInput, "WS1 Design Doc");
    await user.type(
      screen.getByLabelText(/document \/ transcript content/i),
      "WS1 content payload",
    );
    await user.click(
      screen.getByRole("button", { name: /enqueue ingestion/i }),
    );

    expect(
      await screen.findByTestId("ingestion-status-card"),
    ).toHaveTextContent("tx-ws1-receipt");

    await user.selectOptions(screen.getByLabelText("Workspace"), "ws-2");

    await waitFor(() => {
      expect(
        screen.queryByTestId("ingestion-status-card"),
      ).not.toBeInTheDocument();
    });
    expect(screen.getByLabelText(/title/i)).toHaveValue("");
    expect(
      screen.getByLabelText(/document \/ transcript content/i),
    ).toHaveValue("");
  });

  it("3. guards nullish node name and description in filterGraphData search", () => {
    const nodes = [
      {
        id: "node-null-fields",
        node_type: "Component",
        name: null,
        description: null,
        mutation_version: 1,
      },
      {
        id: "stripe-webhook",
        node_type: "Component",
        name: "StripeWebhook",
        description: "Verifies webhook signatures",
        mutation_version: 1,
      },
    ] as unknown as GraphNodeData[];

    const byName = filterGraphData(
      nodes,
      [],
      DEFAULT_NODE_TYPE_FILTERS,
      "webhook",
      true,
    );
    expect(byName.nodes.map((n) => n.id)).toEqual(["stripe-webhook"]);

    const byId = filterGraphData(
      nodes,
      [],
      DEFAULT_NODE_TYPE_FILTERS,
      "node-null-fields",
      true,
    );
    expect(byId.nodes.map((n) => n.id)).toEqual(["node-null-fields"]);
  });

  it("4. clears stale conflict action error alert when switching conflicts and handles missing proposed arrays", async () => {
    const user = userEvent.setup();
    currentPathname = "/conflicts";

    const conflicts: ConflictItem[] = [
      {
        id: "conf-a",
        conflict_type: "slug_collision",
        entity_ids: ["comp-a"],
        existing: { node_type: "Component", description: "Old A" },
        proposed: {
          nodes: [
            {
              id: "comp-a",
              name: "CompA",
              node_type: "Component",
              summary: "New A",
              confidence: 0.9,
            },
          ],
          edges: [],
        },
        base_version: 1,
        created_at: "2026-11-28T10:00:00Z",
      },
      {
        id: "conf-b",
        conflict_type: "dependency_cycle",
        entity_ids: ["svc-x", "svc-y"],
        existing: { edge_type: "DEPENDS_ON", path: ["svc-x", "svc-y"] },
        proposed: { nodes: [], edges: [] },
        base_version: 1,
        created_at: "2026-11-28T10:05:00Z",
      },
    ];

    installFetchMock([
      {
        match: "/auth/me",
        handler: () => ({
          body: {
            user: {
              id: "u-admin",
              github_id: 1,
              login: "alice",
              name: "Alice",
              avatar_url: "",
            },
            workspaces: [{ id: "ws-1", name: "Core", role: "admin" }],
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
            branch_name: "main",
            mutation_version: 2,
            nodes: [],
            edges: [],
            commits: [],
            pending_conflicts_count: 2,
            cache_status: { version: 2 },
          },
        }),
      },
      {
        match: "/conflicts?",
        handler: () => ({ body: { conflicts } }),
      },
      {
        method: "POST",
        match: "/conflicts/conf-a/approve",
        handler: () => ({
          status: 403,
          body: { error: "forbidden" },
        }),
      },
    ]);

    render(<ConflictsPage />);

    expect(await screen.findByTestId("diff-proposed-pane")).toHaveTextContent(
      "CompA",
    );
    await user.click(screen.getByRole("button", { name: /approve & merge/i }));
    expect(await screen.findByRole("alert")).toHaveTextContent(
      /admin role is required/i,
    );

    // Switch selection to conf-b -> error alert must clear
    await user.click(screen.getByRole("option", { name: /dependency_cycle/i }));
    await waitFor(() => {
      expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    });

    // Defensive check on ConflictDiffViewer when proposed.nodes / proposed.edges are undefined
    const malformedConflict = {
      id: "conf-malformed",
      conflict_type: "slug_collision",
      entity_ids: ["x"],
      existing: { node_type: "Component", description: "Old X" },
      proposed: {},
      base_version: 1,
      created_at: "2026-11-28T10:10:00Z",
    } as unknown as ConflictItem;

    render(
      <ConflictDiffViewer conflict={malformedConflict} mutationVersion={2} />,
    );
    expect(screen.getAllByTestId("conflict-diff-viewer").length).toBeGreaterThan(
      0,
    );
  });

  it("5. clears stale branch nodes on loadGraph failure while preserving selectedNodeId on same-branch refresh", async () => {
    installFetchMock([
      {
        match: "/branches/main/graph",
        handler: () => ({
          body: {
            workspace_id: "ws-1",
            branch_id: "br-main",
            branch_name: "main",
            mutation_version: 3,
            nodes: [
              {
                id: "n-main",
                node_type: "Component",
                name: "MainNode",
                description: "Lives on main",
                mutation_version: 3,
              },
            ],
            edges: [
              {
                id: "e-main",
                source: "n-main",
                target: "n-main",
                edge_type: "DEPENDS_ON",
                source_name: "MainNode",
                target_name: "MainNode",
              },
            ],
            commits: [
              {
                id: "c-1",
                transcript_id: "t-1",
                mutation_version: 3,
                nodes_written: 1,
                edges_written: 1,
                created_at: "2026-11-28T10:00:00Z",
              },
            ],
            pending_conflicts_count: 2,
            cache_status: { version: 3 },
          },
        }),
      },
      {
        match: "/branches/missing-branch/graph",
        handler: () => ({
          status: 404,
          body: { error: "branch not found" },
        }),
      },
    ]);

    await useGraphStore.getState().loadGraph("ws-1", "main");
    useGraphStore.getState().setSelectedNodeId("n-main");
    expect(useGraphStore.getState().nodes).toHaveLength(1);

    // Same-branch refresh preserves selectedNodeId when node still exists
    await useGraphStore.getState().loadGraph("ws-1", "main");
    expect(useGraphStore.getState().selectedNodeId).toBe("n-main");

    // Switching to another branch whose fetch fails clears all stale main-branch state
    await useGraphStore.getState().loadGraph("ws-1", "missing-branch");
    const state = useGraphStore.getState();
    expect(state.snapshot).toBeNull();
    expect(state.nodes).toEqual([]);
    expect(state.edges).toEqual([]);
    expect(state.commits).toEqual([]);
    expect(state.pendingConflictsCount).toBe(0);
    expect(state.selectedNodeId).toBeNull();
    expect(state.error).toBe("branch not found");
  });

  it("6. defaults omitted or non-finite cursor x/y to 0 in normalizeRealtimePayload and PresenceOverlay", () => {
    const joinEvent = normalizeRealtimePayload({
      type: "PRESENCE_JOIN",
      user_id: "u-remote",
      login: "alice",
      name: "Alice",
      avatar_url: "",
    });
    expect(joinEvent).toEqual(
      expect.objectContaining({
        type: "PRESENCE_JOIN",
        user_id: "u-remote",
        x: 0,
        y: 0,
      }),
    );

    const nanEvent = normalizeRealtimePayload({
      type: "CURSOR_MOVE",
      user_id: "u-remote",
      login: "alice",
      name: "Alice",
      avatar_url: "",
      x: Number.NaN,
      y: Number.POSITIVE_INFINITY,
    });
    expect(nanEvent).toEqual(
      expect.objectContaining({
        type: "CURSOR_MOVE",
        x: 0,
        y: 0,
      }),
    );

    // Also verify PresenceOverlay directly guards non-finite coordinates
    usePresenceStore.setState({
      collaborators: {
        "u-remote": {
          user_id: "u-remote",
          login: "alice",
          name: "Alice",
          avatar_url: "",
          x: undefined as unknown as number,
          y: Number.NaN,
          focused_node_id: null,
        },
      },
    });

    render(<PresenceOverlay nodes={[]} />);
    const cursor = screen.getByTestId("presence-cursor-u-remote");
    expect(cursor.style.transform).toBe("translate(0px, 0px)");
    expect(cursor.style.transform).not.toContain("NaN");
  });
});
