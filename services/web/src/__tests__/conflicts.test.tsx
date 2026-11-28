import * as React from "react";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import ConflictsPage from "@/app/conflicts/page";
import { MockEventSource, MockWebSocket, installFetchMock } from "@/test/mocks";

vi.mock("next/navigation", () => ({
  useRouter: () => ({ push: vi.fn(), replace: vi.fn() }),
  usePathname: () => "/conflicts",
  useSearchParams: () => new URLSearchParams(),
}));

describe("R4: Conflict Resolution Dashboard & Diff Viewer", () => {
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

  it("displays side-by-side diff, stale base_version badge, Admin approve/reject & 409 handling", async () => {
    const user = userEvent.setup();
    let conflicts = [
      {
        id: "conf-1",
        conflict_type: "slug_collision",
        entity_ids: ["stripe-webhook"],
        existing: {
          node_type: "Component",
          description: "Legacy webhook verification using HMAC SHA-1",
        },
        proposed: {
          nodes: [
            {
              id: "stripe-webhook",
              name: "StripeWebhook",
              node_type: "Component",
              summary: "Ed25519 signature verification with replay window",
              confidence: 0.94,
            },
          ],
          edges: [
            {
              source_id: "stripe-webhook",
              target_id: "audit-log",
              edge_type: "MODIFIES",
            },
          ],
        },
        base_version: 2,
        created_at: "2026-11-28T11:00:00Z",
      },
      {
        id: "conf-2",
        conflict_type: "dependency_cycle",
        entity_ids: ["svc-a", "svc-b"],
        existing: {
          edge_type: "DEPENDS_ON",
          path: ["svc-a", "svc-b", "svc-a"],
        },
        proposed: {
          nodes: [],
          edges: [
            {
              source_id: "svc-b",
              target_id: "svc-a",
              edge_type: "DEPENDS_ON",
            },
          ],
        },
        base_version: 4,
        created_at: "2026-11-28T11:10:00Z",
      },
    ];
    let approveCalls = 0;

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
                mutation_version: 5,
                is_active: true,
              },
            ],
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
            mutation_version: 5,
            nodes: [],
            edges: [],
            commits: [],
            pending_conflicts_count: conflicts.length,
            cache_status: { version: 5 },
          },
        }),
      },
      {
        match: "/branches/main/conflicts?",
        handler: () => ({ body: { conflicts } }),
      },
      {
        method: "POST",
        match: "/conflicts/conf-1/approve",
        handler: () => {
          approveCalls += 1;
          conflicts = conflicts.filter((c) => c.id !== "conf-1");
          return {
            body: {
              mutation_version: 6,
              nodes_written: 1,
              edges_written: 1,
              conflicts_raised: 0,
              versions_behind: 3,
              conflict_id: "conf-1",
            },
          };
        },
      },
      {
        method: "POST",
        match: "/conflicts/conf-2/reject",
        handler: () => ({
          status: 409,
          body: { error: "Conflict conf-2 is already approved" },
        }),
      },
    ]);

    render(<ConflictsPage />);

    // Stale warning badge (5 - 2 = 3 versions behind)
    expect(await screen.findByTestId("stale-badge-conf-1")).toHaveTextContent(
      "3 versions behind",
    );

    // Side-by-side "was" and "now" panes
    expect(screen.getByTestId("diff-existing-pane")).toHaveTextContent(
      "Legacy webhook verification using HMAC SHA-1",
    );
    expect(screen.getByTestId("diff-proposed-pane")).toHaveTextContent(
      "Ed25519 signature verification with replay window",
    );
    expect(screen.getByTestId("diff-proposed-pane")).toHaveTextContent(
      "stripe-webhook --MODIFIES--> audit-log",
    );

    // Admin Approve
    await user.click(screen.getByRole("button", { name: /approve & merge/i }));
    await waitFor(() => expect(approveCalls).toBe(1));
    expect(await screen.findByRole("status")).toHaveTextContent(
      /approved conflict conf-1/i,
    );

    // Now conf-2 is selected; trigger 409 on Reject
    expect(screen.getByTestId("diff-existing-pane")).toHaveTextContent(
      "svc-a -> svc-b -> svc-a",
    );
    await user.click(screen.getByRole("button", { name: /^reject$/i }));
    expect(await screen.findByRole("alert")).toHaveTextContent(
      /already approved/i,
    );
  });

  it("gates Approve/Reject controls for non-Admin (contributor) users", async () => {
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
                name: "main",
                mutation_version: 2,
                is_active: true,
              },
            ],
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
            mutation_version: 2,
            nodes: [],
            edges: [],
            commits: [],
            pending_conflicts_count: 1,
            cache_status: { version: 2 },
          },
        }),
      },
      {
        match: "/branches/main/conflicts?",
        handler: () => ({
          body: {
            conflicts: [
              {
                id: "conf-rbac",
                conflict_type: "constraint_contradiction",
                entity_ids: ["pci-rule"],
                existing: {
                  constraint_id: "pci-rule",
                  description: "No PII logs",
                },
                proposed: { nodes: [], edges: [] },
                base_version: 2,
                created_at: "2026-11-28T11:00:00Z",
              },
            ],
          },
        }),
      },
    ]);

    render(<ConflictsPage />);

    expect(await screen.findByRole("note")).toHaveTextContent(
      /admin role is required/i,
    );
    expect(
      screen.getByRole("button", { name: /approve & merge/i }),
    ).toBeDisabled();
    expect(screen.getByRole("button", { name: /^reject$/i })).toBeDisabled();
  });
});
