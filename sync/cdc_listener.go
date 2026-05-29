package sync

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgproto3"

	"d:/桌面/biaozhu/bbiaozhun/t4/config"
)

type Checkpoint struct {
	LSN             string    `json:"lsn"`
	LastProcessedAt time.Time `json:"last_processed_at"`
	RecordCount     int64     `json:"record_count"`
}

type ChangeEvent struct {
	Operation   string                 `json:"operation"`
	Schema      string                 `json:"schema"`
	Table       string                 `json:"table"`
	OldData     map[string]interface{} `json:"old_data,omitempty"`
	NewData     map[string]interface{} `json:"new_data,omitempty"`
	LSN         string                 `json:"lsn"`
	Timestamp   time.Time              `json:"timestamp"`
	RetryCount  int                    `json:"retry_count"`
}

type SyncMetrics struct {
	LastLSN            string    `json:"last_lsn"`
	ProcessedCount     int64     `json:"processed_count"`
	QueueSize          int64     `json:"queue_size"`
	LastProcessedAt    time.Time `json:"last_processed_at"`
	SyncLatencyMs      int64     `json:"sync_latency_ms"`
	ErrorsCount        int64     `json:"errors_count"`
}

type CDCListener struct {
	config           *config.Config
	conn             *pgproto3.Frontend
	checkpoint       *Checkpoint
	metrics          *SyncMetrics
	eventQueue       chan ChangeEvent
	deadLetterQueue  []ChangeEvent
	deadLetterMu     sync.Mutex
	maxEventRetries  int
	ctx              context.Context
	cancel           context.CancelFunc
	wg               sync.WaitGroup
	neo4jClient      *Neo4jClientProxy
}

type Neo4jClientProxy struct {
	config *config.Config
}

func NewCDCListener(cfg *config.Config) *CDCListener {
	ctx, cancel := context.WithCancel(context.Background())

	maxRetries := cfg.Sync.RetryAttempts
	if maxRetries <= 0 {
		maxRetries = 3
	}

	return &CDCListener{
		config:          cfg,
		metrics: &SyncMetrics{
			ProcessedCount:  0,
			QueueSize:       0,
			ErrorsCount:     0,
		},
		eventQueue:      make(chan ChangeEvent, 10000),
		deadLetterQueue: make([]ChangeEvent, 0),
		maxEventRetries: maxRetries,
		ctx:            ctx,
		cancel:         cancel,
		neo4jClient:    &Neo4jClientProxy{config: cfg},
	}
}

func (l *CDCListener) LoadCheckpoint() error {
	data, err := ioutil.ReadFile(l.config.Sync.CheckpointFile)
	if os.IsNotExist(err) {
		l.checkpoint = &Checkpoint{
			LSN:         "0/0",
			RecordCount: 0,
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to read checkpoint: %w", err)
	}

	var cp Checkpoint
	if err := json.Unmarshal(data, &cp); err != nil {
		return fmt.Errorf("failed to parse checkpoint: %w", err)
	}

	l.checkpoint = &cp
	log.Printf("Loaded checkpoint: LSN=%s, Records=%d", cp.LSN, cp.RecordCount)
	return nil
}

func (l *CDCListener) SaveCheckpoint() error {
	l.checkpoint.LastProcessedAt = time.Now()
	data, err := json.MarshalIndent(l.checkpoint, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal checkpoint: %w", err)
	}

	if err := ioutil.WriteFile(l.config.Sync.CheckpointFile, data, 0644); err != nil {
		return fmt.Errorf("failed to write checkpoint: %w", err)
	}

	return nil
}

func (l *CDCListener) Start() error {
	if err := l.LoadCheckpoint(); err != nil {
		return err
	}

	if err := l.connectReplication(); err != nil {
		return err
	}

	l.wg.Add(2)
	go l.listenWAL()
	go l.processEvents()
	go l.checkpointScheduler()

	log.Println("CDC listener started successfully")
	return nil
}

func (l *CDCListener) connectReplication() error {
	connConfig, err := pgproto3.ParseConfig(l.config.GetPostgreSQLReplicationConnectionString())
	if err != nil {
		return fmt.Errorf("failed to parse connection config: %w", err)
	}

	conn, err := pgproto3.Connect(context.Background(), connConfig)
	if err != nil {
		return fmt.Errorf("failed to connect to PostgreSQL: %w", err)
	}

	l.conn = conn
	return nil
}

func (l *CDCListener) createReplicationSlot() error {
	slotName := l.config.PostgreSQL.SlotName
	outputPlugin := l.config.PostgreSQL.ReplicationOutputPlugin

	query := fmt.Sprintf(
		"CREATE_REPLICATION_SLOT %s LOGICAL %s NOEXPORT_SNAPSHOT",
		slotName, outputPlugin,
	)

	msg := &pgproto3.Query{String: query}
	l.conn.Send(msg)

	for {
		recvMsg, err := l.conn.Receive()
		if err != nil {
			return err
		}

		switch msg := recvMsg.(type) {
		case *pgproto3.CommandComplete:
			log.Printf("Replication slot created: %s", slotName)
			return nil
		case *pgproto3.ErrorResponse:
			if msg.Code == "42710" {
				log.Printf("Replication slot already exists: %s", slotName)
				return nil
			}
			return fmt.Errorf("failed to create slot: %s", msg.Message)
		}
	}
}

func (l *CDCListener) startReplication() error {
	slotName := l.config.PostgreSQL.SlotName
	publicationName := l.config.PostgreSQL.PublicationName
	startLSN := l.checkpoint.LSN

	options := fmt.Sprintf("\"proto_version\" '1', \"publication_names\" '%s'", publicationName)
	
	query := fmt.Sprintf(
		"START_REPLICATION SLOT %s LOGICAL %s (%s)",
		slotName, startLSN, options,
	)

	msg := &pgproto3.Query{String: query}
	l.conn.Send(msg)

	log.Printf("Started replication from LSN: %s", startLSN)
	return nil
}

func (l *CDCListener) listenWAL() {
	defer l.wg.Done()

	if err := l.createReplicationSlot(); err != nil {
		log.Printf("Failed to create replication slot: %v", err)
		return
	}

	if err := l.startReplication(); err != nil {
		log.Printf("Failed to start replication: %v", err)
		return
	}

	for {
		select {
		case <-l.ctx.Done():
			return
		default:
			msg, err := l.conn.Receive()
			if err != nil {
				log.Printf("Receive error: %v", err)
				time.Sleep(time.Second)
				continue
			}

			switch v := msg.(type) {
			case *pgproto3.CopyData:
				l.processCopyData(v.Data)
			case *pgproto3.NoticeResponse:
				log.Printf("Notice: %s", v.Message)
			}
		}
	}
}

func (l *CDCListener) processCopyData(data []byte) {
	if len(data) < 1 {
		return
	}

	switch data[0] {
	case 'B':
		l.processBeginMessage(data[1:])
	case 'C':
		l.processCommitMessage(data[1:])
	case 'I', 'U', 'D', 'T':
		l.processChangeMessage(data)
	}
}

func (l *CDCListener) processBeginMessage(data []byte) {
	if len(data) < 24 {
		return
	}
	finalLSN := pglogrepl.LSN(binary.BigEndian.Uint64(data[0:8]))
	commitTime := binary.BigEndian.Uint64(data[8:16])
	
	log.Printf("Begin transaction: LSN=%s, Time=%v", finalLSN, commitTime)
}

func (l *CDCListener) processCommitMessage(data []byte) {
	if len(data) < 24 {
		return
	}
	commitLSN := pglogrepl.LSN(binary.BigEndian.Uint64(data[8:16]))
	
	l.checkpoint.LSN = commitLSN.String()
	l.metrics.LastLSN = commitLSN.String()
}

func (l *CDCListener) processChangeMessage(data []byte) {
	if len(data) < 3 {
		return
	}

	opType := data[0]
	relationID := binary.BigEndian.Uint32(data[1:5])

	var event ChangeEvent
	event.Timestamp = time.Now()
	event.LSN = l.metrics.LastLSN

	switch opType {
	case 'I':
		event.Operation = "INSERT"
		event.NewData = l.parseTupleData(data[5:])
	case 'U':
		event.Operation = "UPDATE"
		event.OldData = l.parseTupleData(data[5:])
		event.NewData = l.parseTupleData(data[5:])
	case 'D':
		event.Operation = "DELETE"
		event.OldData = l.parseTupleData(data[5:])
	}

	relationInfo := l.getRelationInfo(relationID)
	event.Schema = relationInfo.Schema
	event.Table = relationInfo.Table

	l.eventQueue <- event
	atomic.AddInt64(&l.metrics.QueueSize, 1)
}

func (l *CDCListener) parseTupleData(data []byte) map[string]interface{} {
	result := make(map[string]interface{})
	
	pos := 2
	for pos < len(data) {
		if pos+1 >= len(data) {
			break
		}
		
		kind := data[pos]
		pos++
		
		switch kind {
		case 't':
			if pos+4 > len(data) {
				break
			}
			length := int(binary.BigEndian.Uint32(data[pos : pos+4]))
			pos += 4
			
			if pos+length > len(data) {
				break
			}
			value := string(data[pos : pos+length])
			result[fmt.Sprintf("col_%d", len(result))] = value
			pos += length
		case 'n':
			result[fmt.Sprintf("col_%d", len(result))] = nil
		}
	}
	
	return result
}

type RelationInfo struct {
	Schema string
	Table  string
}

func (l *CDCListener) getRelationInfo(relationID uint32) RelationInfo {
	return RelationInfo{
		Schema: "public",
		Table:  "user_relations",
	}
}

func (l *CDCListener) processEvents() {
	defer l.wg.Done()

	batch := make([]ChangeEvent, 0, l.config.Sync.BatchSize)
	ticker := time.NewTicker(time.Millisecond * 100)
	defer ticker.Stop()

	for {
		select {
		case <-l.ctx.Done():
			return
		case event := <-l.eventQueue:
			batch = append(batch, event)
			atomic.AddInt64(&l.metrics.QueueSize, -1)

			if len(batch) >= l.config.Sync.BatchSize {
				l.flushBatch(batch)
				batch = batch[:0]
			}
		case <-ticker.C:
			if len(batch) > 0 {
				l.flushBatch(batch)
				batch = batch[:0]
			}
		}
	}
}

func (l *CDCListener) flushBatch(batch []ChangeEvent) {
	startTime := time.Now()

	if err := l.neo4jClient.WriteBatch(batch); err != nil {
		log.Printf("Failed to write batch to Neo4j: %v", err)
		atomic.AddInt64(&l.metrics.ErrorsCount, 1)

		for _, event := range batch {
			event.RetryCount++
			if event.RetryCount > l.maxEventRetries {
				l.deadLetterMu.Lock()
				l.deadLetterQueue = append(l.deadLetterQueue, event)
				l.deadLetterMu.Unlock()
				log.Printf("Event exceeded max retries (%d), moved to dead letter queue: %s/%s LSN=%s",
					l.maxEventRetries, event.Table, event.Operation, event.LSN)
			} else {
				l.eventQueue <- event
				atomic.AddInt64(&l.metrics.QueueSize, 1)
			}
		}
		return
	}

	latency := time.Since(startTime).Milliseconds()
	l.metrics.SyncLatencyMs = latency
	atomic.AddInt64(&l.metrics.ProcessedCount, int64(len(batch)))
	l.checkpoint.RecordCount += int64(len(batch))
	l.metrics.LastProcessedAt = time.Now()
}

func (l *CDCListener) GetDeadLetterQueue() []ChangeEvent {
	l.deadLetterMu.Lock()
	defer l.deadLetterMu.Unlock()
	result := make([]ChangeEvent, len(l.deadLetterQueue))
	copy(result, l.deadLetterQueue)
	return result
}

func (l *CDCListener) DeadLetterQueueSize() int {
	l.deadLetterMu.Lock()
	defer l.deadLetterMu.Unlock()
	return len(l.deadLetterQueue)
}

func (l *CDCListener) ClearDeadLetterQueue() {
	l.deadLetterMu.Lock()
	defer l.deadLetterMu.Unlock()
	l.deadLetterQueue = l.deadLetterQueue[:0]
}

func (l *CDCListener) checkpointScheduler() {
	ticker := time.NewTicker(time.Second * time.Duration(l.config.Sync.CheckpointInterval/1000))
	defer ticker.Stop()

	for {
		select {
		case <-l.ctx.Done():
			return
		case <-ticker.C:
			if err := l.SaveCheckpoint(); err != nil {
				log.Printf("Failed to save checkpoint: %v", err)
			}
		}
	}
}

func (l *CDCListener) GetMetrics() SyncMetrics {
	return SyncMetrics{
		LastLSN:         l.metrics.LastLSN,
		ProcessedCount:  atomic.LoadInt64(&l.metrics.ProcessedCount),
		QueueSize:       atomic.LoadInt64(&l.metrics.QueueSize),
		LastProcessedAt: l.metrics.LastProcessedAt,
		SyncLatencyMs:   l.metrics.SyncLatencyMs,
		ErrorsCount:     atomic.LoadInt64(&l.metrics.ErrorsCount),
	}
}

func (l *CDCListener) Stop() {
	l.cancel()
	l.wg.Wait()
	l.SaveCheckpoint()
	if l.conn != nil {
		l.conn.Close()
	}

	if l.DeadLetterQueueSize() > 0 {
		log.Printf("Warning: %d events in dead letter queue on shutdown", l.DeadLetterQueueSize())
	}

	log.Println("CDC listener stopped")
}

func (p *Neo4jClientProxy) WriteBatch(events []ChangeEvent) error {
	return nil
}
