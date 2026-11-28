"use client";

import * as React from "react";
import { FilterSidebar } from "@/components/graph/FilterSidebar";
import { KnowledgeGraphCanvas } from "@/components/graph/KnowledgeGraphCanvas";
import { NodeMetadataSidebar } from "@/components/graph/NodeMetadataSidebar";
import { AppShell } from "@/components/layout/AppShell";

export default function GraphCanvasPage() {
  return (
    <AppShell>
      <div className="flex flex-1 overflow-hidden">
        <FilterSidebar />
        <KnowledgeGraphCanvas />
        <NodeMetadataSidebar />
      </div>
    </AppShell>
  );
}
