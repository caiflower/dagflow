-- DAGFlow schema (SQLite)
-- Matches bun models in internal/dao/model/flow.go, execution_record.go, and auth.go.

-- Flow definition table
CREATE TABLE IF NOT EXISTS "flow" (
    "id"          TEXT    PRIMARY KEY,
    "group_id"    TEXT    NOT NULL DEFAULT 'default',
    "name"        TEXT    NOT NULL,
    "description" TEXT    NOT NULL DEFAULT '',
    "nodes_json"  TEXT,
    "edges_json"  TEXT,
    "version"     INTEGER NOT NULL DEFAULT 1,
    "status"      INTEGER NOT NULL DEFAULT 1,
    "created_by"  TEXT    NOT NULL DEFAULT '',
    "create_time" TEXT,
    "update_time" TEXT
);

CREATE INDEX IF NOT EXISTS idx_flow_group_status ON "flow" ("group_id", "status");
CREATE INDEX IF NOT EXISTS idx_flow_group_name ON "flow" ("group_id", "name");
CREATE INDEX IF NOT EXISTS idx_flow_name ON "flow" ("name");
CREATE INDEX IF NOT EXISTS idx_flow_status ON "flow" ("status");

-- Execution record table
CREATE TABLE IF NOT EXISTS "execution_record" (
    "id"              TEXT NOT NULL,
    "group_id"        TEXT NOT NULL DEFAULT 'default',
    "flow_id"         TEXT NOT NULL,
    "flow_name"       TEXT NOT NULL,
    "task_id"         TEXT NOT NULL,
    "idempotency_key" TEXT,
    "created_at"      TEXT NOT NULL,
    PRIMARY KEY ("id", "created_at")
);

CREATE INDEX IF NOT EXISTS idx_er_group_idempotency ON "execution_record" ("group_id", "idempotency_key");
CREATE INDEX IF NOT EXISTS idx_er_group_created ON "execution_record" ("group_id", "created_at" DESC);
CREATE INDEX IF NOT EXISTS idx_er_flow_created ON "execution_record" ("flow_id", "created_at" DESC);
CREATE INDEX IF NOT EXISTS idx_er_created_at ON "execution_record" ("created_at" DESC);

-- System user table
CREATE TABLE IF NOT EXISTS "sys_user" (
    "id"             TEXT    PRIMARY KEY,
    "username"       TEXT    NOT NULL,
    "display_name"   TEXT    NOT NULL DEFAULT '',
    "email"          TEXT    NOT NULL DEFAULT '',
    "auth_type"      TEXT    NOT NULL,
    "password_hash"  TEXT    NOT NULL DEFAULT '',
    "sso_provider"   TEXT    NOT NULL DEFAULT '',
    "sso_subject"    TEXT    NOT NULL DEFAULT '',
    "is_super_admin" INTEGER NOT NULL DEFAULT 0,
    "status"         INTEGER NOT NULL DEFAULT 1,
    "last_login_at"  TEXT,
    "create_time"    TEXT    NOT NULL,
    "update_time"    TEXT    NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS uk_sys_user_username ON "sys_user" ("username");
CREATE UNIQUE INDEX IF NOT EXISTS uk_sys_user_sso_identity ON "sys_user" ("sso_provider", "sso_subject");
CREATE INDEX IF NOT EXISTS idx_sys_user_status ON "sys_user" ("status");

-- Business group table
CREATE TABLE IF NOT EXISTS "sys_group" (
    "id"          TEXT    PRIMARY KEY,
    "code"        TEXT    NOT NULL,
    "name"        TEXT    NOT NULL,
    "description" TEXT    NOT NULL DEFAULT '',
    "status"      INTEGER NOT NULL DEFAULT 1,
    "create_time" TEXT    NOT NULL,
    "update_time" TEXT    NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS uk_sys_group_code ON "sys_group" ("code");
CREATE INDEX IF NOT EXISTS idx_sys_group_status ON "sys_group" ("status");

-- Role definition table
CREATE TABLE IF NOT EXISTS "sys_role" (
    "id"          TEXT    PRIMARY KEY,
    "group_id"    TEXT    NOT NULL DEFAULT '',
    "code"        TEXT    NOT NULL,
    "name"        TEXT    NOT NULL,
    "description" TEXT    NOT NULL DEFAULT '',
    "is_builtin"  INTEGER NOT NULL DEFAULT 0,
    "status"      INTEGER NOT NULL DEFAULT 1,
    "create_time" TEXT    NOT NULL,
    "update_time" TEXT    NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS uk_sys_role_group_code ON "sys_role" ("group_id", "code");
CREATE INDEX IF NOT EXISTS idx_sys_role_group_id ON "sys_role" ("group_id");

-- Role menu permission table
CREATE TABLE IF NOT EXISTS "sys_role_menu" (
    "id"          INTEGER PRIMARY KEY AUTOINCREMENT,
    "role_id"     TEXT    NOT NULL,
    "menu_key"    TEXT    NOT NULL,
    "create_time" TEXT    NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS uk_sys_role_menu_pair ON "sys_role_menu" ("role_id", "menu_key");
CREATE INDEX IF NOT EXISTS idx_sys_role_menu_key ON "sys_role_menu" ("menu_key");

-- User-group-role membership table
CREATE TABLE IF NOT EXISTS "sys_user_group" (
    "id"          INTEGER PRIMARY KEY AUTOINCREMENT,
    "user_id"     TEXT    NOT NULL,
    "group_id"    TEXT    NOT NULL,
    "role_id"     TEXT    NOT NULL,
    "create_time" TEXT    NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS uk_sys_user_group_pair ON "sys_user_group" ("user_id", "group_id");
CREATE INDEX IF NOT EXISTS idx_sys_user_group_gid ON "sys_user_group" ("group_id");
CREATE INDEX IF NOT EXISTS idx_sys_user_group_rid ON "sys_user_group" ("role_id");

-- Client SDK AK/SK credential table
CREATE TABLE IF NOT EXISTS "sys_access_key" (
    "id"                TEXT    PRIMARY KEY,
    "name"              TEXT    NOT NULL,
    "access_key"        TEXT    NOT NULL,
    "secret_key_cipher" TEXT    NOT NULL,
    "group_id"          TEXT    NOT NULL,
    "scopes_json"       TEXT    NOT NULL DEFAULT '["*"]',
    "status"            INTEGER NOT NULL DEFAULT 1,
    "expires_at"        TEXT,
    "last_used_at"      TEXT,
    "created_by"        TEXT    NOT NULL DEFAULT '',
    "create_time"       TEXT    NOT NULL,
    "update_time"       TEXT    NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS uk_sys_access_key_ak ON "sys_access_key" ("access_key");
CREATE INDEX IF NOT EXISTS idx_sys_access_key_group_status ON "sys_access_key" ("group_id", "status");

-- Group 级加密环境变量表
CREATE TABLE IF NOT EXISTS "group_env_var" (
    "id" VARCHAR(64) NOT NULL PRIMARY KEY,
    "group_id" VARCHAR(64) NOT NULL,
    "env_key" VARCHAR(128) NOT NULL,
    "value_cipher" TEXT NOT NULL,
    "description" VARCHAR(512) NOT NULL DEFAULT '',
    "created_by" VARCHAR(64) NOT NULL DEFAULT '',
    "create_time" DATETIME NOT NULL,
    "update_time" DATETIME NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_group_env_var_group_env_key ON "group_env_var" ("group_id", "env_key");
CREATE INDEX IF NOT EXISTS idx_group_env_var_group_id ON "group_env_var" ("group_id");
