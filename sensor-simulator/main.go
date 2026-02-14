package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

// SensorReading represents a single sensor measurement
type SensorReading struct {
	SectorID    string    `json:"sector_id"`
	Moisture    float64   `json:"moisture_pct"`
	PH          float64   `json:"ph_level"`
	Temperature float64   `json:"temp_celsius"`
	Timestamp   time.Time `json:"timestamp"`
}

// SensorSimulator simulates a single field sector
type SensorSimulator struct {
	sectorID         string
	gatewayURL       string
	baselineMoisture float64
	mu               sync.Mutex
}

// NewSensorSimulator creates a new sensor simulator for a sector
func NewSensorSimulator(sectorID, gatewayURL string) *SensorSimulator {
	return &SensorSimulator{
		sectorID:         sectorID,
		gatewayURL:       gatewayURL,
		baselineMoisture: 40.0 + rand.Float64()*20.0, // 40-60%
	}
}

// Start begins the sensor data generation loop
func (s *SensorSimulator) Start(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	ticker := time.NewTicker(5 * time.Second) // Send data every 5 seconds
	defer ticker.Stop()

	log.Printf("Sensor %s started (baseline moisture: %.1f%%)", s.sectorID, s.baselineMoisture)

	for {
		select {
		case <-ctx.Done():
			log.Printf("Sensor %s shutting down", s.sectorID)
			return
		case <-ticker.C:
			reading := s.generateReading()
			if err := s.sendReading(reading); err != nil {
				log.Printf("Sensor %s: failed to send reading: %v", s.sectorID, err)
			}
		}
	}
}

// generateReading creates realistic sensor data with drift
func (s *SensorSimulator) generateReading() SensorReading {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Simulate moisture decreasing over time (evaporation)
	s.baselineMoisture -= rand.Float64() * 0.5 // Lose 0-0.5% per reading

	// Add some random variation
	moisture := s.baselineMoisture + (rand.Float64()-0.5)*2.0

	// Prevent negative moisture
	if moisture < 0 {
		moisture = 0
	}

	// Occasionally simulate irrigation (moisture spike)
	if rand.Float64() < 0.05 { // 5% chance
		moisture = 65.0 + rand.Float64()*10.0
		s.baselineMoisture = moisture
		log.Printf("Sensor %s: Irrigation detected! Moisture spike to %.1f%%", s.sectorID, moisture)
	}

	return SensorReading{
		SectorID:    s.sectorID,
		Moisture:    moisture,
		PH:          6.5 + (rand.Float64()-0.5)*1.0,  // pH 6.0-7.0
		Temperature: 22.0 + (rand.Float64()-0.5)*8.0, // 18-26°C
		Timestamp:   time.Now(),
	}
}

// sendReading posts the sensor data to the edge gateway
func (s *SensorSimulator) sendReading(reading SensorReading) error {
	data, err := json.Marshal(reading)
	if err != nil {
		return fmt.Errorf("marshal error: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "POST", s.gatewayURL+"/sensor-data", bytes.NewBuffer(data))
	if err != nil {
		return fmt.Errorf("request creation error: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("request error: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("gateway returned status %d", resp.StatusCode)
	}

	log.Printf("Sensor %s: Moisture=%.1f%%, pH=%.1f, Temp=%.1f°C",
		reading.SectorID, reading.Moisture, reading.PH, reading.Temperature)

	return nil
}

func main() {
	gatewayURL := os.Getenv("GATEWAY_URL")
	if gatewayURL == "" {
		gatewayURL = "http://edge-gateway:8080"
	}

	numSensors := 10 // Simulate 10 field sectors
	if sensorCount := os.Getenv("SENSOR_COUNT"); sensorCount != "" {
		fmt.Sscanf(sensorCount, "%d", &numSensors)
	}

	rand.Seed(time.Now().UnixNano())

	// Context for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Wait group for all sensor goroutines
	var wg sync.WaitGroup

	// Start all sensor simulators
	for i := 1; i <= numSensors; i++ {
		sectorID := fmt.Sprintf("SECTOR-%03d", i)
		simulator := NewSensorSimulator(sectorID, gatewayURL)

		wg.Add(1)
		go simulator.Start(ctx, &wg)

		time.Sleep(100 * time.Millisecond) // Stagger startup
	}

	log.Printf("Started %d sensor simulators", numSensors)

	// Wait for interrupt signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	<-sigChan

	log.Println("Shutdown signal received, stopping sensors...")
	cancel()
	wg.Wait()
	log.Println("All sensors stopped")
}
