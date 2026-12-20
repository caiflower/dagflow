-- DAGFlow schema (SQLite)
-- Matches bun models in internal/dao/model/flow.go and execution_record.go.

-- Flow definition table
CREATE TABLE IF NOT EXISTS "flow" (
    "id"          TEXT    PRIMARY KEY,
    "name"        TEXT    NOT NULL,
    "description" TEXT    NOT NULL DEFAULT '',
    "nodes_json"  TEXT,
    "edges_json"  TEXT,
    "version"     INTEGER NOT NULL DEFAULT 1,
    "status"      INTEGER NOT NULL DEFAULT 1,
    "create_time" TEXT,
    "update_time" TEXT
);

CREATE INDEX IF NOT EXISTS idx_flow_name ON "flow" ("name");
CREATE INDEX IF NOT EXISTS idx_flow_status ON "flow" ("status");

-- Execution record table
CREATE TABLE IF NOT EXISTS "execution_record" (
    "id"              TEXT NOT NULL,
    "flow_id"         TEXT NOT NULL,
    "flow_name"       TEXT NOT NULL,
    "task_id"         TEXT NOT NULL,
    "idempotency_key" TEXT,
    "created_at"      TEXT NOT NULL,
    PRIMARY KEY ("id", "created_at")
);

CREATE INDEX IF NOT EXISTS idx_er_idempotency_key ON "execution_record" ("idempotency_key");
CREATE INDEX IF NOT EXISTS idx_er_flow_created ON "execution_record" ("flow_id", "created_at" DESC);
CREATE INDEX IF NOT EXISTS idx_er_created_at ON "execution_record" ("created_at" DESC);
