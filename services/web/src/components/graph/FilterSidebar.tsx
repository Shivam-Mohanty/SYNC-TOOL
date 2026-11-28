"use client";

import * as React from "react";
import { Filter, RotateCcw, Search } from "lucide-react";
import { ALL_NODE_TYPES, NODE_TYPE_META } from "@/lib/utils";
import { computeNodeCounts, useGraphStore } from "@/stores/graph-store";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";

export function FilterSidebar() {
  const nodes = useGraphStore((s) => s.nodes);
  const nodeTypeFilters = useGraphStore((s) => s.nodeTypeFilters);
  const searchQuery = useGraphStore((s) => s.searchQuery);
  const filterActive = useGraphStore((s) => s.filterActive);
  const toggleNodeType = useGraphStore((s) => s.toggleNodeType);
  const setSearchQuery = useGraphStore((s) => s.setSearchQuery);
  const setFilterActive = useGraphStore((s) => s.setFilterActive);
  const resetFilters = useGraphStore((s) => s.resetFilters);

  const counts = React.useMemo(() => computeNodeCounts(nodes), [nodes]);

  return (
    <aside
      aria-label="Knowledge graph filters"
      className="flex w-64 shrink-0 flex-col border-r border-slate-800 bg-slate-950/90 p-4"
    >
      <div className="mb-4 flex items-center justify-between">
        <h2 className="text-xs font-bold uppercase tracking-wider text-slate-300">
          KNOWLEDGE GRAPH
        </h2>
        <span className="font-mono text-xs text-slate-500">
          {nodes.length} total
        </span>
      </div>

      <div className="mb-4 space-y-1.5">
        <label htmlFor="graph-node-search" className="sr-only">
          Search Nodes
        </label>
        <div className="relative">
          <Search className="pointer-events-none absolute left-2.5 top-2.5 h-3.5 w-3.5 text-slate-500" />
          <Input
            id="graph-node-search"
            value={searchQuery}
            onChange={(e) => setSearchQuery(e.target.value)}
            placeholder="Search Nodes..."
            className="pl-8 text-xs"
          />
        </div>
      </div>

      <div className="mb-4 space-y-2">
        <div className="text-[11px] font-semibold uppercase tracking-wide text-slate-400">
          Node Types
        </div>
        {ALL_NODE_TYPES.map((nodeType) => {
          const meta = NODE_TYPE_META[nodeType];
          const checked = nodeTypeFilters[nodeType];
          const count = counts[nodeType];
          return (
            <label
              key={nodeType}
              className="flex cursor-pointer items-center justify-between rounded-md border border-slate-800/80 bg-slate-900/60 px-2.5 py-2 text-xs text-slate-200 hover:border-slate-700"
            >
              <span className="flex items-center gap-2">
                <input
                  type="checkbox"
                  checked={checked}
                  onChange={() => toggleNodeType(nodeType)}
                  className="h-3.5 w-3.5 rounded border-slate-600 bg-slate-900 text-sky-500 focus:ring-sky-500"
                />
                <span
                  className="h-2 w-2 rounded-full"
                  style={{ backgroundColor: meta.dotColor }}
                />
                <span>
                  {meta.pluralLabel} ({count})
                </span>
              </span>
            </label>
          );
        })}
      </div>

      <div className="mt-auto space-y-2 border-t border-slate-800 pt-3">
        <Button
          size="sm"
          variant={filterActive ? "default" : "outline"}
          aria-pressed={filterActive}
          onClick={() => setFilterActive(!filterActive)}
          className="w-full justify-center"
        >
          <Filter className="h-3.5 w-3.5" />
          <span>{filterActive ? "Filter Active" : "Filter Paused"}</span>
        </Button>

        <Button
          size="sm"
          variant="ghost"
          onClick={resetFilters}
          className="w-full justify-center text-xs text-slate-400"
        >
          <RotateCcw className="h-3.5 w-3.5" />
          <span>Reset Filters</span>
        </Button>
      </div>
    </aside>
  );
}
