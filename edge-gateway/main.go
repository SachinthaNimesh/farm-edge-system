package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

// SensorReading represents incoming sensor data
type SensorReading struct {
	SectorID    string    `json:"sector_id"`
	Moisture    float64   `json:"moisture_pct"`
	PH          float64   `json:"ph_level"`
	Temperature float64   `json:"temp_celsius"`
	Timestamp   time.Time `json:"timestamp"`
}

// WaterUsageReport is sent to the cloud
type WaterUsageReport struct {
	Timestamp        time.Time      `json:"timestamp"`
	TotalIrrigations int            `json:"total_irrigations"`
	SectorDetails    map[string]int `json:"sector_details"`
}

// CircuitBreakerState represents the cloud connection status
type CircuitBreakerState int

const (
	StateClosed   CircuitBreakerState = iota // Cloud is reachable
	StateOpen                                // Cloud is down, skip attempts
	StateHalfOpen                            // Testing if cloud is back
)

// CircuitBreaker manages cloud connectivity
type CircuitBreaker struct {
	state            CircuitBreakerState
	failureCount     int
	successCount     int
	lastAttempt      time.Time
	mu               sync.RWMutex
	failureThreshold int
	successThreshold int
	timeout          time.Duration
}

// NewCircuitBreaker creates a circuit breaker for cloud connectivity
func NewCircuitBreaker() *CircuitBreaker {
	return &CircuitBreaker{
		state:            StateClosed,
		failureThreshold: 3,                // Open after 3 failures
		successThreshold: 2,                // Close after 2 successes
		timeout:          30 * time.Second, // Try again after 30s
	}
}

// CanAttempt checks if we should try to contact the cloud
func (cb *CircuitBreaker) CanAttempt() bool {
	cb.mu.RLock()
	defer cb.mu.RUnlock()

	if cb.state == StateClosed {
		return true
	}
	if cb.state == StateOpen && time.Since(cb.lastAttempt) > cb.timeout {
		return true // Time to test connection
	}
	return false
}

// RecordSuccess records a successful cloud communication
func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.failureCount = 0
	cb.lastAttempt = time.Now()

	if cb.state == StateHalfOpen {
		cb.successCount++
		if cb.successCount >= cb.successThreshold {
			cb.state = StateClosed
			cb.successCount = 0
			log.Println("Circuit Breaker: CLOSED - Cloud connection restored")
		}
	}
}

// RecordFailure records a failed cloud communication
func (cb *CircuitBreaker) RecordFailure() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.successCount = 0
	cb.lastAttempt = time.Now()
	cb.failureCount++

	if cb.state == StateClosed && cb.failureCount >= cb.failureThreshold {
		cb.state = StateOpen
		log.Println("Circuit Breaker: OPEN - Cloud unreachable, operating in offline mode")
	} else if cb.state == StateHalfOpen {
		cb.state = StateOpen
		log.Println("Circuit Breaker: OPEN - Cloud still unreachable")
	}
}

// EdgeGateway is the main controller
type EdgeGateway struct {
	sensorDataChan    chan SensorReading
	irrigationLog     map[string]int // Sector → irrigation count
	circuitBreaker    *CircuitBreaker
	cloudURL          string
	moistureThreshold float64
	mu                sync.Mutex
	bufferedReports   []WaterUsageReport
}

// NewEdgeGateway creates a new edge gateway controller
func NewEdgeGateway(cloudURL string) *EdgeGateway {
	return &EdgeGateway{
		sensorDataChan:    make(chan SensorReading, 1000), // Buffer 1000 readings
		irrigationLog:     make(map[string]int),
		circuitBreaker:    NewCircuitBreaker(),
		cloudURL:          cloudURL,
		moistureThreshold: 30.0, // Trigger irrigation below 30%
		bufferedReports:   make([]WaterUsageReport, 0),
	}
}

// HandleSensorData receives POST requests from sensors
func (eg *EdgeGateway) HandleSensorData(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var reading SensorReading
	if err := json.NewDecoder(r.Body).Decode(&reading); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	// Non-blocking send to channel
	select {
	case eg.sensorDataChan <- reading:
		w.WriteHeader(http.StatusOK)
	default:
		log.Println("Warning: Sensor data channel full, dropping reading")
		http.Error(w, "Gateway overloaded", http.StatusServiceUnavailable)
	}
}

// ProcessSensorData handles incoming sensor readings
func (eg *EdgeGateway) ProcessSensorData(ctx context.Context) {
	syncTicker := time.NewTicker(60 * time.Second) // Sync to cloud every minute
	defer syncTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("Sensor data processor shutting down")
			return

		case reading := <-eg.sensorDataChan:
			eg.handleReading(reading)

		case <-syncTicker.C:
			eg.syncToCloud()
		}
	}
}

// handleReading processes a single sensor reading and makes irrigation decisions
func (eg *EdgeGateway) handleReading(reading SensorReading) {
	// LOCAL DECISION MAKING - This is the core of edge computing
	if reading.Moisture < eg.moistureThreshold {
		eg.triggerIrrigation(reading.SectorID, reading.Moisture)
	}
}

// triggerIrrigation activates irrigation for a sector
func (eg *EdgeGateway) triggerIrrigation(sectorID string, currentMoisture float64) {
	eg.mu.Lock()
	eg.irrigationLog[sectorID]++
	count := eg.irrigationLog[sectorID]
	eg.mu.Unlock()

	log.Printf("🌊 IRRIGATION TRIGGERED: %s (Moisture: %.1f%%) - Event #%d",
		sectorID, currentMoisture, count)

	// In a real system, this would send a signal to a valve controller
	// For now, we just log the action
}

// syncToCloud attempts to send irrigation data to the cloud
func (eg *EdgeGateway) syncToCloud() {
	// Check circuit breaker before attempting
	if !eg.circuitBreaker.CanAttempt() {
		log.Println("Cloud sync skipped - circuit breaker is OPEN")
		eg.bufferReport()
		return
	}

	eg.mu.Lock()
	report := eg.generateReport()

	// Include any buffered reports
	allReports := append([]WaterUsageReport{report}, eg.bufferedReports...)
	eg.mu.Unlock()

	if eg.sendToCloud(allReports) {
		eg.circuitBreaker.RecordSuccess()
		eg.mu.Lock()
		eg.bufferedReports = eg.bufferedReports[:0] // Clear buffer on success
		eg.mu.Unlock()
		log.Printf("✅ Cloud sync successful - sent %d report(s)", len(allReports))
	} else {
		eg.circuitBreaker.RecordFailure()
		eg.bufferReport()
	}
}

// generateReport creates a water usage report
func (eg *EdgeGateway) generateReport() WaterUsageReport {
	totalIrrigations := 0
	sectorDetails := make(map[string]int)

	for sector, count := range eg.irrigationLog {
		totalIrrigations += count
		sectorDetails[sector] = count
	}

	return WaterUsageReport{
		Timestamp:        time.Now(),
		TotalIrrigations: totalIrrigations,
		SectorDetails:    sectorDetails,
	}
}

// bufferReport stores a report for later transmission
func (eg *EdgeGateway) bufferReport() {
	eg.mu.Lock()
	defer eg.mu.Unlock()

	report := eg.generateReport()
	eg.bufferedReports = append(eg.bufferedReports, report)

	log.Printf("📦 Buffered report - Total buffered: %d", len(eg.bufferedReports))
}

// sendToCloud attempts to send reports to the cloud API
func (eg *EdgeGateway) sendToCloud(reports []WaterUsageReport) bool {
	data, err := json.Marshal(reports)
	if err != nil {
		log.Printf("Failed to marshal reports: %v", err)
		return false
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "POST", eg.cloudURL+"/water-usage", bytes.NewBuffer(data))
	if err != nil {
		log.Printf("Failed to create request: %v", err)
		return false
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Printf("Cloud communication failed: %v", err)
		return false
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		log.Printf("Cloud returned status %d", resp.StatusCode)
		return false
	}

	return true
}

func main() {
	cloudURL := os.Getenv("CLOUD_URL")
	if cloudURL == "" {
		cloudURL = "http://cloud-api:9000"
	}

	gateway := NewEdgeGateway(cloudURL)

	// HTTP server for receiving sensor data
	mux := http.NewServeMux()
	mux.HandleFunc("/sensor-data", gateway.HandleSensorData)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "OK")
	})

	server := &http.Server{
		Addr:    ":8080",
		Handler: mux,
	}

	// Start sensor data processor
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go gateway.ProcessSensorData(ctx)

	// Start HTTP server
	go func() {
		log.Println("Edge Gateway listening on :8080")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %v", err)
		}
	}()

	// Wait for interrupt signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	<-sigChan

	log.Println("Shutdown signal received")
	cancel()

	// Graceful shutdown
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("Server shutdown error: %v", err)
	}

	log.Println("Edge Gateway stopped")
}
