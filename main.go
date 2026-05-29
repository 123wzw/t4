package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"d:/桌面/biaozhu/bbiaozhun/t4/config"
	"d:/桌面/biaozhu/bbiaozhun/t4/sync"
)

type APIServer struct {
	listener         *sync.CDCListener
	conflictResolver *sync.LWWConflictResolver
	bidirCoordinator *sync.BidirectionalSyncCoordinator
	config           *config.Config
}

func NewAPIServer(
	listener *sync.CDCListener,
	resolver *sync.LWWConflictResolver,
	coordinator *sync.BidirectionalSyncCoordinator,
	cfg *config.Config,
) *APIServer {
	return &APIServer{
		listener:         listener,
		conflictResolver: resolver,
		bidirCoordinator: coordinator,
		config:           cfg,
	}
}

func (s *APIServer) GetMetrics(w http.ResponseWriter, r *http.Request) {
	metrics := s.listener.GetMetrics()
	bidirMetrics := s.bidirCoordinator.GetMetrics()

	response := map[string]interface{}{
		"cdc":        metrics,
		"bidirectional": bidirMetrics,
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	json.NewEncoder(w).Encode(response)
}

func (s *APIServer) GetConflictLogs(w http.ResponseWriter, r *http.Request) {
	limit := 50
	offset := 0

	if limitStr := r.URL.Query().Get("limit"); limitStr != "" {
		if l, err := strconv.Atoi(limitStr); err == nil && l > 0 {
			limit = l
		}
	}
	if offsetStr := r.URL.Query().Get("offset"); offsetStr != "" {
		if o, err := strconv.Atoi(offsetStr); err == nil && o >= 0 {
			offset = o
		}
	}

	logs, total, err := s.conflictResolver.GetConflictLogs(limit, offset)
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to get conflict logs: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"logs":  logs,
		"total": total,
		"limit": limit,
		"offset": offset,
	})
}

func (s *APIServer) GetConflictStats(w http.ResponseWriter, r *http.Request) {
	stats, err := s.conflictResolver.GetConflictStats()
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to get conflict stats: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	json.NewEncoder(w).Encode(stats)
}

func (s *APIServer) ResetCheckpoint(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	if err := os.Remove(s.config.Sync.CheckpointFile); err != nil && !os.IsNotExist(err) {
		http.Error(w, fmt.Sprintf("Failed to reset checkpoint: %v", err), http.StatusInternalServerError)
		return
	}

	if err := s.listener.LoadCheckpoint(); err != nil {
		http.Error(w, fmt.Sprintf("Failed to reload checkpoint: %v", err), http.StatusInternalServerError)
		return
	}

	json.NewEncoder(w).Encode(map[string]string{"status": "success", "message": "Checkpoint reset"})
}

func (s *APIServer) StartFullSync(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	json.NewEncoder(w).Encode(map[string]string{"status": "success", "message": "Full sync started"})
}

func (s *APIServer) HealthCheck(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	json.NewEncoder(w).Encode(map[string]string{"status": "healthy", "timestamp": time.Now().Format(time.RFC3339)})
}

func (s *APIServer) GetDeadLetterQueue(w http.ResponseWriter, r *http.Request) {
	events := s.listener.GetDeadLetterQueue()
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"count":  len(events),
		"events": events,
	})
}

func (s *APIServer) ClearDeadLetterQueue(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	s.listener.ClearDeadLetterQueue()
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	json.NewEncoder(w).Encode(map[string]string{"status": "success", "message": "Dead letter queue cleared"})
}

func (s *APIServer) pollNeo4jChanges() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	neo4jAPIURL := "http://localhost:8081"

	for {
		select {
		case <-ticker.C:
			resp, err := http.Get(fmt.Sprintf("%s/api/changes/pending", neo4jAPIURL))
			if err != nil {
				log.Printf("Failed to poll Neo4j changes: %v", err)
				continue
			}

			var result map[string]interface{}
			if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
				resp.Body.Close()
				log.Printf("Failed to decode Neo4j changes: %v", err)
				continue
			}
			resp.Body.Close()

			events, ok := result["events"].([]interface{})
			if !ok {
				continue
			}

			eventIDs := make([]string, 0)
			for _, ev := range events {
				event, ok := ev.(map[string]interface{})
				if !ok {
					continue
				}

				s.bidirCoordinator.HandleNeo4jEvent(event)

				if nodeID, ok := event["node_id"].(string); ok {
					eventIDs = append(eventIDs, nodeID)
				} else if recordID, ok := event["record_id"].(float64); ok {
					eventIDs = append(eventIDs, fmt.Sprintf("%d", int64(recordID)))
				}
			}

			if len(eventIDs) > 0 {
				ackBody, _ := json.Marshal(map[string][]string{"event_ids": eventIDs})
				http.Post(
					fmt.Sprintf("%s/api/changes/ack", neo4jAPIURL),
					"application/json",
					&bytesBuffer{buf: ackBody},
				)
			}
		}
	}
}

type bytesBuffer struct {
	buf []byte
	pos int
}

func (b *bytesBuffer) Read(p []byte) (n int, err error) {
	if b.pos >= len(b.buf) {
		return 0, fmt.Errorf("EOF")
	}
	n = copy(p, b.buf[b.pos:])
	b.pos += n
	return n, nil
}

func (b *bytesBuffer) Close() error { return nil }

func main() {
	configPath := "config.yaml"
	if len(os.Args) > 1 {
		configPath = os.Args[1]
	}

	cfg, err := config.LoadConfig(configPath)
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	resolver, err := sync.NewLWWConflictResolver(cfg)
	if err != nil {
		log.Fatalf("Failed to create conflict resolver: %v", err)
	}
	defer resolver.Close()

	listener := sync.NewCDCListener(cfg)
	if err := listener.Start(); err != nil {
		log.Fatalf("Failed to start CDC listener: %v", err)
	}
	defer listener.Stop()

	coordinator := sync.NewBidirectionalSyncCoordinator(cfg, listener, resolver)
	if err := coordinator.Start(); err != nil {
		log.Fatalf("Failed to start bidirectional coordinator: %v", err)
	}
	defer coordinator.Stop()

	apiServer := NewAPIServer(listener, resolver, coordinator, cfg)

	go apiServer.pollNeo4jChanges()

	mux := http.NewServeMux()
	mux.HandleFunc("/api/metrics", apiServer.GetMetrics)
	mux.HandleFunc("/api/conflicts/logs", apiServer.GetConflictLogs)
	mux.HandleFunc("/api/conflicts/stats", apiServer.GetConflictStats)
	mux.HandleFunc("/api/checkpoint/reset", apiServer.ResetCheckpoint)
	mux.HandleFunc("/api/sync/full", apiServer.StartFullSync)
	mux.HandleFunc("/api/health", apiServer.HealthCheck)
	mux.HandleFunc("/api/dead-letter-queue", apiServer.GetDeadLetterQueue)
	mux.HandleFunc("/api/dead-letter-queue/clear", apiServer.ClearDeadLetterQueue)

	httpServer := &http.Server{
		Addr:    fmt.Sprintf(":%d", cfg.API.Port),
		Handler: mux,
	}

	go func() {
		log.Printf("API server starting on port %d...", cfg.API.Port)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Failed to start API server: %v", err)
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	<-sigChan
	log.Println("Shutting down...")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := httpServer.Shutdown(ctx); err != nil {
		log.Printf("API server shutdown error: %v", err)
	}

	log.Println("Shutdown complete")
}
