package main

import (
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

// WaterUsageReport represents data from the edge
type WaterUsageReport struct {
	Timestamp        time.Time      `json:"timestamp"`
	TotalIrrigations int            `json:"total_irrigations"`
	SectorDetails    map[string]int `json:"sector_details"`
}

// CloudDashboard stores aggregated farm data
type CloudDashboard struct {
	reports []WaterUsageReport
	mu      sync.RWMutex
}

// NewCloudDashboard creates a new dashboard
func NewCloudDashboard() *CloudDashboard {
	return &CloudDashboard{
		reports: make([]WaterUsageReport, 0),
	}
}

// HandleWaterUsage receives water usage reports from edge gateways
func (cd *CloudDashboard) HandleWaterUsage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var reports []WaterUsageReport
	if err := json.NewDecoder(r.Body).Decode(&reports); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	cd.mu.Lock()
	cd.reports = append(cd.reports, reports...)
	totalReports := len(cd.reports)
	cd.mu.Unlock()

	totalIrrigations := 0
	for _, report := range reports {
		totalIrrigations += report.TotalIrrigations
	}

	log.Printf("☁️  Received %d report(s) - Total irrigations: %d - Database size: %d reports",
		len(reports), totalIrrigations, totalReports)

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":  "success",
		"message": fmt.Sprintf("Stored %d reports", len(reports)),
	})
}

// HandleGetReports returns all stored reports
func (cd *CloudDashboard) HandleGetReports(w http.ResponseWriter, r *http.Request) {
	cd.mu.RLock()
	defer cd.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(cd.reports)
}

// HandleSummary provides aggregated statistics
func (cd *CloudDashboard) HandleSummary(w http.ResponseWriter, r *http.Request) {
	cd.mu.RLock()
	defer cd.mu.RUnlock()

	totalIrrigations := 0
	sectorTotals := make(map[string]int)

	for _, report := range cd.reports {
		totalIrrigations += report.TotalIrrigations
		for sector, count := range report.SectorDetails {
			sectorTotals[sector] += count
		}
	}

	summary := map[string]interface{}{
		"total_reports":     len(cd.reports),
		"total_irrigations": totalIrrigations,
		"sector_totals":     sectorTotals,
		"last_update":       time.Now(),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(summary)
}

func main() {
	dashboard := NewCloudDashboard()

	mux := http.NewServeMux()
	mux.HandleFunc("/water-usage", dashboard.HandleWaterUsage)
	mux.HandleFunc("/reports", dashboard.HandleGetReports)
	mux.HandleFunc("/summary", dashboard.HandleSummary)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "OK")
	})

	server := &http.Server{
		Addr:    ":9000",
		Handler: mux,
	}

	go func() {
		log.Println("Cloud Dashboard API listening on :9000")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %v", err)
		}
	}()

	// Wait for interrupt signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	<-sigChan

	log.Println("Shutdown signal received")
	log.Println("Cloud API stopped")
}
