package sync

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"sync"
	"time"

	_ "github.com/lib/pq"

	"d:/桌面/biaozhu/bbiaozhun/t4/config"
)

type RecordState struct {
	ID             int64
	LastModifiedAt time.Time
	SyncSource     string
	SyncVersion    int64
	Data           map[string]interface{}
}

type ConflictInfo struct {
	ID                int64
	TableName         string
	RecordID          int64
	FieldName         string
	PGValue           string
	Neo4jValue        string
	PGTimestamp       time.Time
	Neo4jTimestamp    time.Time
	ResolutionStrategy string
	WinnerSource      string
	ResolvedAt        time.Time
	ResolvedValue     string
}

type ConflictResolution struct {
	Resolved  bool
	Winner    string
	Timestamp time.Time
	Value     interface{}
}

type LWWConflictResolver struct {
	config        *config.Config
	db            *sql.DB
	conflictLogs  []ConflictInfo
	conflictMu    sync.RWMutex
	lastProcessed time.Time
}

func NewLWWConflictResolver(cfg *config.Config) (*LWWConflictResolver, error) {
	connStr := fmt.Sprintf("host=%s port=%d dbname=%s user=%s password=%s sslmode=disable",
		cfg.PostgreSQL.Host,
		cfg.PostgreSQL.Port,
		cfg.PostgreSQL.Database,
		cfg.PostgreSQL.User,
		cfg.PostgreSQL.Password,
	)

	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to PostgreSQL: %w", err)
	}

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping PostgreSQL: %w", err)
	}

	return &LWWConflictResolver{
		config:       cfg,
		db:           db,
		conflictLogs: make([]ConflictInfo, 0),
	}, nil
}

func (r *LWWConflictResolver) Close() {
	if r.db != nil {
		r.db.Close()
	}
}

func (r *LWWConflictResolver) DetectAndResolve(
	tableName string,
	recordID int64,
	pgState *RecordState,
	neo4jState *RecordState,
	eventSource string,
) (*ConflictResolution, bool, error) {

	if pgState == nil || neo4jState == nil {
		return nil, false, nil
	}

	if pgState.LastModifiedAt.Equal(neo4jState.LastModifiedAt) &&
		pgState.SyncVersion == neo4jState.SyncVersion {
		return nil, false, nil
	}

	resolved := true
	var winner string
	var finalValue interface{}
	var winnerTimestamp time.Time

	switch {
	case pgState.LastModifiedAt.After(neo4jState.LastModifiedAt):
		winner = "PG"
		winnerTimestamp = pgState.LastModifiedAt
		finalValue = pgState.Data
	case neo4jState.LastModifiedAt.After(pgState.LastModifiedAt):
		winner = "NEO4J"
		winnerTimestamp = neo4jState.LastModifiedAt
		finalValue = neo4jState.Data
	default:
		if pgState.SyncVersion > neo4jState.SyncVersion {
			winner = "PG"
			winnerTimestamp = pgState.LastModifiedAt
			finalValue = pgState.Data
		} else {
			winner = "NEO4J"
			winnerTimestamp = neo4jState.LastModifiedAt
			finalValue = neo4jState.Data
		}
	}

	resolution := &ConflictResolution{
		Resolved:  resolved,
		Winner:    winner,
		Timestamp: winnerTimestamp,
		Value:     finalValue,
	}

	if winner == "PG" && eventSource == "PG" {
		return resolution, false, nil
	}
	if winner == "NEO4J" && eventSource == "NEO4J" {
		return resolution, false, nil
	}

	conflictInfo := ConflictInfo{
		TableName:          tableName,
		RecordID:           recordID,
		PGValue:            fmt.Sprintf("%v", pgState.Data),
		Neo4jValue:         fmt.Sprintf("%v", neo4jState.Data),
		PGTimestamp:        pgState.LastModifiedAt,
		Neo4jTimestamp:     neo4jState.LastModifiedAt,
		ResolutionStrategy: "LWW",
		WinnerSource:       winner,
		ResolvedAt:         time.Now(),
		ResolvedValue:      fmt.Sprintf("%v", finalValue),
	}

	if err := r.PersistConflictLog(conflictInfo); err != nil {
		log.Printf("Failed to persist conflict log: %v", err)
	}

	r.conflictMu.Lock()
	r.conflictLogs = append(r.conflictLogs, conflictInfo)
	if len(r.conflictLogs) > 1000 {
		r.conflictLogs = r.conflictLogs[len(r.conflictLogs)-1000:]
	}
	r.conflictMu.Unlock()

	return resolution, true, nil
}

func (r *LWWConflictResolver) PersistConflictLog(conflict ConflictInfo) error {
	query := `
		SELECT log_conflict_resolution(
			$1, $2, $3, $4, $5, $6, $7, $8, $9
		)
	`

	var logID int64
	err := r.db.QueryRow(
		query,
		conflict.TableName,
		conflict.RecordID,
		conflict.FieldName,
		conflict.PGValue,
		conflict.Neo4jValue,
		conflict.PGTimestamp,
		conflict.Neo4jTimestamp,
		conflict.WinnerSource,
		conflict.ResolvedValue,
	).Scan(&logID)

	if err != nil {
		return fmt.Errorf("failed to log conflict resolution: %w", err)
	}

	conflict.ID = logID
	return nil
}

func (r *LWWConflictResolver) GetPGRecordState(tableName string, recordID int64) (*RecordState, error) {
	var query string
	switch tableName {
	case "users":
		query = `
			SELECT id, last_modified_at, sync_source, sync_version,
				   username, email, display_name
			FROM users WHERE id = $1
		`
	case "user_relations":
		query = `
			SELECT id, last_modified_at, sync_source, sync_version,
				   from_user_id, to_user_id, relation_type
			FROM user_relations WHERE id = $1
		`
	default:
		return nil, fmt.Errorf("unsupported table: %s", tableName)
	}

	var state RecordState
	var id int64
	var lastMod time.Time
	var syncSource string
	var syncVersion int64

	row := r.db.QueryRow(query, recordID)

	switch tableName {
	case "users":
		var username, email, displayName sql.NullString
		err := row.Scan(&id, &lastMod, &syncSource, &syncVersion,
			&username, &email, &displayName)
		if err != nil {
			return nil, err
		}
		state.Data = map[string]interface{}{
			"username":     username.String,
			"email":        email.String,
			"display_name": displayName.String,
		}
	case "user_relations":
		var fromUserID, toUserID sql.NullInt64
		var relationType sql.NullString
		err := row.Scan(&id, &lastMod, &syncSource, &syncVersion,
			&fromUserID, &toUserID, &relationType)
		if err != nil {
			return nil, err
		}
		state.Data = map[string]interface{}{
			"from_user_id":  fromUserID.Int64,
			"to_user_id":    toUserID.Int64,
			"relation_type": relationType.String,
		}
	}

	state.ID = id
	state.LastModifiedAt = lastMod
	state.SyncSource = syncSource
	state.SyncVersion = syncVersion

	return &state, nil
}

func (r *LWWConflictResolver) GetConflictLogs(limit int, offset int) ([]ConflictInfo, int64, error) {
	r.conflictMu.RLock()
	defer r.conflictMu.RUnlock()

	countQuery := `SELECT COUNT(*) FROM sync_conflict_logs`
	var total int64
	err := r.db.QueryRow(countQuery).Scan(&total)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to count conflict logs: %w", err)
	}

	query := `
		SELECT id, table_name, record_id, field_name, pg_value, neo4j_value,
			   pg_timestamp, neo4j_timestamp, resolution_strategy,
			   winner_source, resolved_at, resolved_value
		FROM sync_conflict_logs
		ORDER BY resolved_at DESC
		LIMIT $1 OFFSET $2
	`

	rows, err := r.db.Query(query, limit, offset)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to query conflict logs: %w", err)
	}
	defer rows.Close()

	logs := make([]ConflictInfo, 0)
	for rows.Next() {
		var log ConflictInfo
		var pgTimestamp, neo4jTimestamp, resolvedAt sql.NullTime
		var fieldName, pgValue, neo4jValue, resolvedValue sql.NullString

		err := rows.Scan(
			&log.ID, &log.TableName, &log.RecordID, &fieldName,
			&pgValue, &neo4jValue, &pgTimestamp, &neo4jTimestamp,
			&log.ResolutionStrategy, &log.WinnerSource, &resolvedAt, &resolvedValue,
		)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to scan conflict log: %w", err)
		}

		log.FieldName = fieldName.String
		log.PGValue = pgValue.String
		log.Neo4jValue = neo4jValue.String
		log.ResolvedValue = resolvedValue.String
		if pgTimestamp.Valid {
			log.PGTimestamp = pgTimestamp.Time
		}
		if neo4jTimestamp.Valid {
			log.Neo4jTimestamp = neo4jTimestamp.Time
		}
		if resolvedAt.Valid {
			log.ResolvedAt = resolvedAt.Time
		}

		logs = append(logs, log)
	}

	return logs, total, nil
}

func (r *LWWConflictResolver) ApplyResolutionToPG(
	ctx context.Context,
	tableName string,
	recordID int64,
	data map[string]interface{},
	syncSource string,
) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	var query string
	switch tableName {
	case "users":
		query = `
			UPDATE users
			SET username = $1, email = $2, display_name = $3, sync_source = $4
			WHERE id = $5
		`
		_, err = tx.ExecContext(ctx, query,
			data["username"], data["email"], data["display_name"],
			syncSource, recordID,
		)
	case "user_relations":
		query = `
			UPDATE user_relations
			SET from_user_id = $1, to_user_id = $2, relation_type = $3, sync_source = $4
			WHERE id = $5
		`
		_, err = tx.ExecContext(ctx, query,
			data["from_user_id"], data["to_user_id"], data["relation_type"],
			syncSource, recordID,
		)
	default:
		return fmt.Errorf("unsupported table: %s", tableName)
	}

	if err != nil {
		return fmt.Errorf("failed to update record: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	log.Printf("Applied conflict resolution to PG: table=%s id=%d source=%s",
		tableName, recordID, syncSource)
	return nil
}

func (r *LWWConflictResolver) GetConflictStats() (map[string]interface{}, error) {
	query := `
		SELECT
			COUNT(*) as total,
			COUNT(CASE WHEN winner_source = 'PG' THEN 1 END) as pg_wins,
			COUNT(CASE WHEN winner_source = 'NEO4J' THEN 1 END) as neo4j_wins,
			COUNT(CASE WHEN resolved_at >= NOW() - INTERVAL '24 hours' THEN 1 END) as last_24h
		FROM sync_conflict_logs
	`

	var total, pgWins, neo4jWins, last24h int64
	err := r.db.QueryRow(query).Scan(&total, &pgWins, &neo4jWins, &last24h)
	if err != nil {
		return nil, fmt.Errorf("failed to get conflict stats: %w", err)
	}

	return map[string]interface{}{
		"total_conflicts": total,
		"pg_wins":         pgWins,
		"neo4j_wins":      neo4jWins,
		"last_24h":        last24h,
	}, nil
}
