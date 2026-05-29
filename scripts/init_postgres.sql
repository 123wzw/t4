-- PostgreSQL 初始化脚本
-- 启用逻辑复制
ALTER SYSTEM SET wal_level = 'logical';
ALTER SYSTEM SET max_replication_slots = 10;
ALTER SYSTEM SET max_wal_senders = 10;

-- 创建用户表
CREATE TABLE IF NOT EXISTS users (
    id BIGSERIAL PRIMARY KEY,
    username VARCHAR(255) NOT NULL UNIQUE,
    email VARCHAR(255) NOT NULL UNIQUE,
    display_name VARCHAR(255),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    last_modified_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    sync_source VARCHAR(50) DEFAULT 'PG',
    sync_version BIGINT DEFAULT 1
);

-- 创建用户关系表
CREATE TABLE IF NOT EXISTS user_relations (
    id BIGSERIAL PRIMARY KEY,
    from_user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    to_user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    relation_type VARCHAR(50) NOT NULL DEFAULT 'FOLLOWS',
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    last_modified_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    sync_source VARCHAR(50) DEFAULT 'PG',
    sync_version BIGINT DEFAULT 1,
    UNIQUE(from_user_id, to_user_id, relation_type)
);

-- 创建冲突日志表
CREATE TABLE IF NOT EXISTS sync_conflict_logs (
    id BIGSERIAL PRIMARY KEY,
    table_name VARCHAR(255) NOT NULL,
    record_id BIGINT NOT NULL,
    field_name VARCHAR(255),
    pg_value TEXT,
    neo4j_value TEXT,
    pg_timestamp TIMESTAMP WITH TIME ZONE,
    neo4j_timestamp TIMESTAMP WITH TIME ZONE,
    resolution_strategy VARCHAR(50) DEFAULT 'LWW',
    winner_source VARCHAR(50),
    resolved_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    resolved_value TEXT
);

CREATE INDEX IF NOT EXISTS idx_conflict_logs_table ON sync_conflict_logs(table_name);
CREATE INDEX IF NOT EXISTS idx_conflict_logs_time ON sync_conflict_logs(resolved_at DESC);

-- 创建索引
CREATE INDEX IF NOT EXISTS idx_user_relations_from ON user_relations(from_user_id);
CREATE INDEX IF NOT EXISTS idx_user_relations_to ON user_relations(to_user_id);
CREATE INDEX IF NOT EXISTS idx_user_relations_type ON user_relations(relation_type);
CREATE INDEX IF NOT EXISTS idx_users_last_modified ON users(last_modified_at DESC);
CREATE INDEX IF NOT EXISTS idx_relations_last_modified ON user_relations(last_modified_at DESC);

-- 创建更新时间和同步源触发器
CREATE OR REPLACE FUNCTION update_sync_metadata()
RETURNS TRIGGER AS $$
BEGIN
    NEW.last_modified_at = CURRENT_TIMESTAMP;
    IF NEW.sync_source IS NULL OR NEW.sync_source = '' THEN
        NEW.sync_source = 'PG';
    END IF;
    IF TG_OP = 'INSERT' THEN
        NEW.sync_version = 1;
    ELSE
        NEW.sync_version = COALESCE(OLD.sync_version, 0) + 1;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS users_sync_metadata ON users;
CREATE TRIGGER users_sync_metadata
    BEFORE INSERT OR UPDATE ON users
    FOR EACH ROW
    EXECUTE FUNCTION update_sync_metadata();

DROP TRIGGER IF EXISTS user_relations_sync_metadata ON user_relations;
CREATE TRIGGER user_relations_sync_metadata
    BEFORE INSERT OR UPDATE ON user_relations
    FOR EACH ROW
    EXECUTE FUNCTION update_sync_metadata();

-- 创建冲突日志函数
CREATE OR REPLACE FUNCTION log_conflict_resolution(
    p_table_name VARCHAR,
    p_record_id BIGINT,
    p_field_name VARCHAR,
    p_pg_value TEXT,
    p_neo4j_value TEXT,
    p_pg_timestamp TIMESTAMP WITH TIME ZONE,
    p_neo4j_timestamp TIMESTAMP WITH TIME ZONE,
    p_winner_source VARCHAR,
    p_resolved_value TEXT
) RETURNS BIGINT AS $$
DECLARE
    v_log_id BIGINT;
BEGIN
    INSERT INTO sync_conflict_logs (
        table_name, record_id, field_name, pg_value, neo4j_value,
        pg_timestamp, neo4j_timestamp, winner_source, resolved_value
    ) VALUES (
        p_table_name, p_record_id, p_field_name, p_pg_value, p_neo4j_value,
        p_pg_timestamp, p_neo4j_timestamp, p_winner_source, p_resolved_value
    ) RETURNING id INTO v_log_id;
    RETURN v_log_id;
END;
$$ LANGUAGE plpgsql VOLATILE;

-- 创建发布 - 包含新字段
DROP PUBLICATION IF EXISTS neo4j_sync_publication;
CREATE PUBLICATION neo4j_sync_publication FOR TABLE users, user_relations;

-- 重启后生效
-- SELECT pg_reload_conf();
