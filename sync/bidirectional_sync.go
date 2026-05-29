package sync

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"log"
	"net/http"
	"sync"
	"time"

	"d:/桌面/biaozhu/bbiaozhun/t4/config"
)

type BidirectionalSyncCoordinator struct {
	config           *config.Config
	pgListener       *CDCListener
	conflictResolver *LWWConflictResolver
	neo4jAPIURL      string
	running          bool
	pgEventChan      chan ChangeEvent
	neo4jEventChan   chan map[string]interface{}
	metrics          *BidirectionalMetrics
	ctx              context.Context
	cancel           context.CancelFunc
	wg               sync.WaitGroup
}

type BidirectionalMetrics struct {
	PGToNeo4jCount      int64
	Neo4jToPGCount      int64
	ConflictCount       int64
	PGWins              int64
	Neo4JWins           int64
	LastConflictTime    time.Time
}

type Neo4jSyncRequest struct {
	Events []ChangeEvent `json:"events"`
}

func NewBidirectionalSyncCoordinator(
	cfg *config.Config,
	pgListener *CDCListener,
	resolver *LWWConflictResolver,
) *BidirectionalSyncCoordinator {
	ctx, cancel := context.WithCancel(context.Background())

	return &BidirectionalSyncCoordinator{
		config:           cfg,
		pgListener:       pgListener,
		conflictResolver: resolver,
		neo4jAPIURL:      "http://localhost:8081",
		pgEventChan:      make(chan ChangeEvent, 1000),
		neo4jEventChan:   make(chan map[string]interface{}, 1000),
		metrics:          &BidirectionalMetrics{},
		ctx:              ctx,
		cancel:           cancel,
	}
}

func (c *BidirectionalSyncCoordinator) Start() error {
	c.running = true

	c.wg.Add(2)
	go c.processPGEvents()
	go c.processNeo4jEvents()

	log.Println("Bidirectional sync coordinator started")
	return nil
}

func (c *BidirectionalSyncCoordinator) Stop() {
	c.running = false
	c.cancel()
	c.wg.Wait()
	log.Println("Bidirectional sync coordinator stopped")
}

func (c *BidirectionalSyncCoordinator) HandlePGEvent(event ChangeEvent) {
	if event.Table == "sync_conflict_logs" {
		return
	}
	c.pgEventChan <- event
}

func (c *BidirectionalSyncCoordinator) HandleNeo4jEvent(event map[string]interface{}) {
	c.neo4jEventChan <- event
}

func (c *BidirectionalSyncCoordinator) processPGEvents() {
	defer c.wg.Done()

	batch := make([]ChangeEvent, 0, c.config.Sync.BatchSize)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return
		case event := <-c.pgEventChan:
			if err := c.processPGEventWithConflictCheck(event); err != nil {
				log.Printf("Error processing PG event: %v", err)
				continue
			}

			batch = append(batch, event)
			if len(batch) >= c.config.Sync.BatchSize {
				c.sendBatchToNeo4j(batch)
				batch = batch[:0]
			}
		case <-ticker.C:
			if len(batch) > 0 {
				c.sendBatchToNeo4j(batch)
				batch = batch[:0]
			}
		}
	}
}

func (c *BidirectionalSyncCoordinator) processPGEventWithConflictCheck(event ChangeEvent) error {
	if event.Operation == "DELETE" {
		return nil
	}

	recordID := c.getRecordID(event)
	if recordID == 0 {
		return nil
	}

	pgState, err := c.conflictResolver.GetPGRecordState(event.Table, recordID)
	if err != nil {
		return fmt.Errorf("failed to get PG state: %w", err)
	}

	neo4jState, err := c.getNeo4jRecordState(event.Table, recordID)
	if err != nil {
		log.Printf("Warning: could not get Neo4j state: %v", err)
		return nil
	}

	if pgState == nil || neo4jState == nil {
		return nil
	}

	resolution, hasConflict, err := c.conflictResolver.DetectAndResolve(
		event.Table,
		recordID,
		pgState,
		neo4jState,
		"PG",
	)
	if err != nil {
		return fmt.Errorf("conflict detection failed: %w", err)
	}

	if hasConflict {
		c.handleConflict(resolution, event.Table, recordID, "PG")
	}

	return nil
}

func (c *BidirectionalSyncCoordinator) processNeo4jEvents() {
	defer c.wg.Done()

	for {
		select {
		case <-c.ctx.Done():
			return
		case event := <-c.neo4jEventChan:
			if err := c.processNeo4jEventWithConflictCheck(event); err != nil {
				log.Printf("Error processing Neo4j event: %v", err)
			}
		}
	}
}

func (c *BidirectionalSyncCoordinator) processNeo4jEventWithConflictCheck(event map[string]interface{}) error {
	tableName, _ := event["table"].(string)
	recordID := c.getRecordIDFromMap(event)
	if tableName == "" || recordID == 0 {
		return nil
	}

	neo4jState := c.mapToRecordState(event)
	pgState, err := c.conflictResolver.GetPGRecordState(tableName, recordID)
	if err != nil {
		log.Printf("Warning: could not get PG state: %v", err)
		return nil
	}

	if pgState == nil || neo4jState == nil {
		data, _ := event["data"].(map[string]interface{})
		return c.applyNeo4jToPG(tableName, recordID, data)
	}

	resolution, hasConflict, err := c.conflictResolver.DetectAndResolve(
		tableName,
		recordID,
		pgState,
		neo4jState,
		"NEO4J",
	)
	if err != nil {
		return fmt.Errorf("conflict detection failed: %w", err)
	}

	if hasConflict {
		c.handleConflict(resolution, tableName, recordID, "NEO4J")
	} else {
		data, _ := event["data"].(map[string]interface{})
		return c.applyNeo4jToPG(tableName, recordID, data)
	}

	return nil
}

func (c *BidirectionalSyncCoordinator) handleConflict(
	resolution *ConflictResolution,
	tableName string,
	recordID int64,
	eventSource string,
) {
	if resolution == nil {
		return
	}

	atomicAdd(&c.metrics.ConflictCount, 1)
	c.metrics.LastConflictTime = time.Now()

	if resolution.Winner == "PG" {
		atomicAdd(&c.metrics.PGWins, 1)
		data, ok := resolution.Value.(map[string]interface{})
		if !ok {
			return
		}
		c.applyPGToNeo4j(tableName, recordID, data)
	} else if resolution.Winner == "NEO4J" {
		atomicAdd(&c.metrics.Neo4JWins, 1)
		data, ok := resolution.Value.(map[string]interface{})
		if !ok {
			return
		}
		c.applyNeo4jToPG(tableName, recordID, data)
	}
}

func (c *BidirectionalSyncCoordinator) sendBatchToNeo4j(batch []ChangeEvent) {
	req := Neo4jSyncRequest{Events: batch}
	body, err := json.Marshal(req)
	if err != nil {
		log.Printf("Failed to marshal batch: %v", err)
		return
	}

	url := fmt.Sprintf("%s/api/write/batch", c.neo4jAPIURL)
	resp, err := http.Post(url, "application/json", bytes.NewBuffer(body))
	if err != nil {
		log.Printf("Failed to send batch to Neo4j: %v", err)
		for _, event := range batch {
			event.RetryCount++
			if event.RetryCount <= c.config.Sync.RetryAttempts {
				c.pgEventChan <- event
			}
		}
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := ioutil.ReadAll(resp.Body)
		log.Printf("Neo4j batch write failed (%d): %s", resp.StatusCode, string(respBody))
		return
	}

	atomicAdd(&c.metrics.PGToNeo4jCount, int64(len(batch)))
}

func (c *BidirectionalSyncCoordinator) applyPGToNeo4j(tableName string, recordID int64, data map[string]interface{}) {
	event := ChangeEvent{
		Operation: "UPDATE",
		Table:     tableName,
		NewData:   data,
		Timestamp: time.Now(),
	}

	recordIDInterface := interface{}(recordID)
	if tableName == "users" {
		event.NewData["id"] = recordIDInterface
	} else if tableName == "user_relations" {
		event.NewData["id"] = recordIDInterface
	}

	c.sendBatchToNeo4j([]ChangeEvent{event})
}

func (c *BidirectionalSyncCoordinator) applyNeo4jToPG(tableName string, recordID int64, data map[string]interface{}) error {
	err := c.conflictResolver.ApplyResolutionToPG(
		c.ctx,
		tableName,
		recordID,
		data,
		"NEO4J",
	)
	if err != nil {
		return fmt.Errorf("failed to apply Neo4j change to PG: %w", err)
	}

	atomicAdd(&c.metrics.Neo4jToPGCount, 1)
	log.Printf("Applied Neo4j change to PG: table=%s id=%d", tableName, recordID)
	return nil
}

func (c *BidirectionalSyncCoordinator) getRecordID(event ChangeEvent) int64 {
	if event.NewData != nil {
		if id, ok := event.NewData["id"].(int64); ok {
			return id
		}
		if id, ok := event.NewData["id"].(float64); ok {
			return int64(id)
		}
	}
	if event.OldData != nil {
		if id, ok := event.OldData["id"].(int64); ok {
			return id
		}
		if id, ok := event.OldData["id"].(float64); ok {
			return int64(id)
		}
	}
	return 0
}

func (c *BidirectionalSyncCoordinator) getRecordIDFromMap(event map[string]interface{}) int64 {
	if recordID, ok := event["record_id"].(int64); ok {
		return recordID
	}
	if recordID, ok := event["record_id"].(float64); ok {
		return int64(recordID)
	}
	if data, ok := event["data"].(map[string]interface{}); ok {
		if id, ok := data["id"].(int64); ok {
			return id
		}
		if id, ok := data["id"].(float64); ok {
			return int64(id)
		}
	}
	return 0
}

func (c *BidirectionalSyncCoordinator) mapToRecordState(event map[string]interface{}) *RecordState {
	lastModifiedStr, _ := event["last_modified_at"].(string)
	lastModified, err := time.Parse(time.RFC3339, lastModifiedStr)
	if err != nil {
		lastModified = time.Now()
	}

	syncSource, _ := event["sync_source"].(string)
	syncVersion, _ := event["sync_version"].(int)
	data, _ := event["data"].(map[string]interface{})

	return &RecordState{
		LastModifiedAt: lastModified,
		SyncSource:     syncSource,
		SyncVersion:    int64(syncVersion),
		Data:           data,
	}
}

func (c *BidirectionalSyncCoordinator) getNeo4jRecordState(tableName string, recordID int64) (*RecordState, error) {
	url := fmt.Sprintf("%s/api/record/%s/%d/state", c.neo4jAPIURL, tableName, recordID)
	resp, err := http.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Neo4j API returned status %d", resp.StatusCode)
	}

	var result map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}

	if result["id"] == nil {
		return nil, nil
	}

	return c.mapToRecordState(result), nil
}

func (c *BidirectionalSyncCoordinator) GetMetrics() map[string]interface{} {
	conflictStats, _ := c.conflictResolver.GetConflictStats()

	return map[string]interface{}{
		"pg_to_neo4j_count": atomicLoad(&c.metrics.PGToNeo4jCount),
		"neo4j_to_pg_count": atomicLoad(&c.metrics.Neo4jToPGCount),
		"total_conflicts":   atomicLoad(&c.metrics.ConflictCount),
		"pg_wins":           atomicLoad(&c.metrics.PGWins),
		"neo4j_wins":        atomicLoad(&c.metrics.Neo4JWins),
		"last_conflict_time": func() string {
			if c.metrics.LastConflictTime.IsZero() {
				return ""
			}
			return c.metrics.LastConflictTime.Format(time.RFC3339)
		}(),
		"conflict_stats": conflictStats,
	}
}

func atomicAdd(ptr *int64, delta int64) {
	if ptr != nil {
		*ptr += delta
	}
}

func atomicLoad(ptr *int64) int64 {
	if ptr == nil {
		return 0
	}
	return *ptr
}
