-- 002_phase6_queen_graphrag.sql
-- Phase 6: local FastEmbed bge-small-en-v1.5 embeddings (384 dims) + Context Conflict proposals.

LOAD 'age';
SET search_path = public, ag_catalog, "$user";  -- keep relational tables in public; use_age() prepends ag_catalog for Cypher sessions

-- Pre-Phase-6 rows were 1536-dim SHA-256 placeholders, not real embeddings.
-- Drop them; nodes are re-embedded on their next context commit.
DROP INDEX IF EXISTS idx_ee_knn;
DELETE FROM entity_embeddings;
ALTER TABLE entity_embeddings ALTER COLUMN embedding TYPE vector(384);
CREATE INDEX IF NOT EXISTS idx_ee_knn ON entity_embeddings
    USING hnsw (embedding vector_cosine_ops) WITH (m = 16, ef_construction = 64);

-- Conflicting mutations are withheld from the graph and parked here for human sign-off.
CREATE TABLE IF NOT EXISTS context_conflicts (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    workspace_id  UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    branch_id     UUID NOT NULL REFERENCES branches(id) ON DELETE CASCADE,
    transcript_id UUID REFERENCES transcripts(id) ON DELETE SET NULL,
    conflict_type VARCHAR(40) NOT NULL
        CHECK (conflict_type IN ('slug_collision', 'dependency_cycle', 'constraint_contradiction')),
    entity_ids    TEXT[] NOT NULL,
    existing      JSONB NOT NULL,   -- current graph state (the "was" side of the diff)
    proposed      JSONB NOT NULL,   -- withheld nodes/edges in ContextExtractionResult shape (the "now" side)
    base_version  BIGINT NOT NULL,  -- branch mutation_version at detection time
    status        VARCHAR(20) NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'approved', 'rejected')),
    resolved_by   UUID,
    resolved_at   TIMESTAMPTZ,
    created_at    TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_conflicts_pending
    ON context_conflicts(workspace_id, branch_id) WHERE status = 'pending';
