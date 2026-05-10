// AgriPulse — Kafka Worker Pool
package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ── Data models ───────────────────────────────────────────────────────────────
// Timestamp is a string from Python ISO format — parse manually.

type SensorReading struct {
	FarmID       string  `json:"farm_id"`
	Timestamp    string  `json:"timestamp"`   // raw ISO string from Python
	SoilMoisture float64 `json:"soil_moisture"`
	Temperature  float64 `json:"temperature"`
	Humidity     float64 `json:"humidity"`
	SoilPH       float64 `json:"soil_ph"`
	SoilTemp     float64 `json:"soil_temp"`
	LightLux     float64 `json:"light_lux"`
	Anomaly      bool    `json:"anomaly"`
}

// ParsedTime converts the ISO timestamp string to time.Time
func (r SensorReading) ParsedTime() (time.Time, error) {
	// Try multiple formats Python might produce
	formats := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05.999999-07:00",
		"2006-01-02T15:04:05.999999+00:00",
	}
	for _, f := range formats {
		if t, err := time.Parse(f, r.Timestamp); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot parse timestamp: %q", r.Timestamp)
}

type WeatherEvent struct {
	FarmID     string  `json:"farm_id"`
	Timestamp  string  `json:"timestamp"`
	Condition  string  `json:"condition"`
	RainfallMM float64 `json:"rainfall_mm"`
	WindKmh    float64 `json:"wind_kmh"`
	UVIndex    float64 `json:"uv_index"`
}

// ── Alert rules ───────────────────────────────────────────────────────────────

type AlertLevel string

const (
	AlertWarning  AlertLevel = "WARNING"
	AlertCritical AlertLevel = "CRITICAL"
)

type Alert struct {
	FarmID    string     `json:"FarmID"`
	FarmName  string     `json:"FarmName"`  // human-readable name, e.g. "Sharma Farm"
	Timestamp time.Time  `json:"Timestamp"`
	Level     AlertLevel `json:"Level"`
	Rule      string     `json:"Rule"`
	Value     float64    `json:"Value"`
	Threshold float64    `json:"Threshold"`
}

// ── Alert cooldown tracker ────────────────────────────────────────────────────
// Prevents the same (farm, rule) pair from firing more than once per cooldown
// window. Multiple farms can still fire the same rule simultaneously — the key
// is per-farm, so FARM-001/heat_stress and FARM-002/heat_stress are independent.
//
// We use time.Now() (wall clock) rather than the sensor timestamp so the
// cooldown is always measured in real elapsed time, not simulated time.

const alertCooldown = 5 * time.Minute

type cooldownKey struct {
	farmID string
	rule   string
}

type alertCooldownTracker struct {
	mu   sync.Mutex
	last map[cooldownKey]time.Time
}

func newCooldownTracker() *alertCooldownTracker {
	return &alertCooldownTracker{last: make(map[cooldownKey]time.Time)}
}

// allow returns true if the alert should fire (cooldown has elapsed).
// It updates the last-fired time when returning true.
func (t *alertCooldownTracker) allow(farmID, rule string) bool {
	k := cooldownKey{farmID, rule}
	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	if last, ok := t.last[k]; ok && now.Sub(last) < alertCooldown {
		return false
	}
	t.last[k] = now
	return true
}

func evaluateRules(r SensorReading, cooldown *alertCooldownTracker) []Alert {
	var alerts []Alert

	type rule struct {
		name      string
		value     float64
		threshold float64
		cmp       func(v, t float64) bool
		level     AlertLevel
	}

	rules := []rule{
		{"drought",       r.SoilMoisture, 20.0, func(v, t float64) bool { return v < t }, AlertCritical},
		{"low_moisture",  r.SoilMoisture, 35.0, func(v, t float64) bool { return v < t }, AlertWarning},
		{"waterlogged",   r.SoilMoisture, 88.0, func(v, t float64) bool { return v > t }, AlertCritical},
		{"heat_stress",   r.Temperature,  40.0, func(v, t float64) bool { return v > t }, AlertWarning},
		{"frost_risk",    r.Temperature,   2.0, func(v, t float64) bool { return v < t }, AlertCritical},
		{"acid_soil",     r.SoilPH,        5.5, func(v, t float64) bool { return v < t }, AlertWarning},
		{"alkaline_soil", r.SoilPH,        8.0, func(v, t float64) bool { return v > t }, AlertWarning},
	}

	ts, _ := r.ParsedTime()
	for _, rule := range rules {
		if rule.cmp(rule.value, rule.threshold) {
			if !cooldown.allow(r.FarmID, rule.name) {
				continue // same farm+rule fired within the last 5 minutes — suppress
			}
			alerts = append(alerts, Alert{
				FarmID: r.FarmID, Timestamp: ts,
				Level: rule.level, Rule: rule.name,
				Value: rule.value, Threshold: rule.threshold,
			})
		}
	}
	return alerts
}

// ── Batch writer ──────────────────────────────────────────────────────────────

type batchWriter struct {
	pool       *pgxpool.Pool
	readings   []SensorReading
	mu         sync.Mutex
	batchSize  int
	flushEvery time.Duration
}

func newBatchWriter(pool *pgxpool.Pool) *batchWriter {
	bw := &batchWriter{
		pool:       pool,
		batchSize:  50,
		flushEvery: 5 * time.Second,
	}
	go bw.periodicFlush()
	return bw
}

func (bw *batchWriter) add(r SensorReading) {
	bw.mu.Lock()
	bw.readings = append(bw.readings, r)
	shouldFlush := len(bw.readings) >= bw.batchSize
	bw.mu.Unlock()
	if shouldFlush {
		bw.flush()
	}
}

func (bw *batchWriter) periodicFlush() {
	ticker := time.NewTicker(bw.flushEvery)
	for range ticker.C {
		bw.flush()
	}
}

func (bw *batchWriter) flush() {
	bw.mu.Lock()
	if len(bw.readings) == 0 {
		bw.mu.Unlock()
		return
	}
	batch := bw.readings
	bw.readings = nil
	bw.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Build rows — parse timestamp for each reading
	rows := make([][]interface{}, 0, len(batch))
	skipped := 0
	for _, r := range batch {
		ts, err := r.ParsedTime()
		if err != nil {
			log.Printf("[WARN] skipping reading with bad timestamp: %v", err)
			skipped++
			continue
		}
		rows = append(rows, []interface{}{
			r.FarmID, ts, r.SoilMoisture,
			r.Temperature, r.Humidity, r.SoilPH,
			r.SoilTemp, r.LightLux, r.Anomaly,
		})
	}

	if len(rows) == 0 {
		log.Printf("[WARN] flush: all %d readings had bad timestamps", skipped)
		return
	}

	n, err := bw.pool.CopyFrom(
		ctx,
		pgx.Identifier{"sensor_readings"},
		[]string{"farm_id", "time", "soil_moisture", "temperature",
			"humidity", "soil_ph", "soil_temp", "light_lux", "anomaly"},
		pgx.CopyFromRows(rows),
	)
	if err != nil {
		log.Printf("[ERROR] batch write failed (rows=%d skipped=%d): %v", len(rows), skipped, err)
		// Fallback: try inserting one by one to isolate the bad row
		bw.flushOneByOne(ctx, rows)
		return
	}
	log.Printf("[DB] flushed %d readings to TimescaleDB (skipped=%d)", n, skipped)
}

// flushOneByOne is the fallback when CopyFrom fails — inserts row by row
// so we can see exactly which row causes the error.
func (bw *batchWriter) flushOneByOne(ctx context.Context, rows [][]interface{}) {
	ok, fail := 0, 0
	for _, row := range rows {
		_, err := bw.pool.Exec(ctx, `
			INSERT INTO sensor_readings
				(farm_id, time, soil_moisture, temperature, humidity, soil_ph, soil_temp, light_lux, anomaly)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
			ON CONFLICT DO NOTHING
		`, row...)
		if err != nil {
			log.Printf("[ERROR] single insert failed farm=%v time=%v: %v", row[0], row[1], err)
			fail++
		} else {
			ok++
		}
	}
	log.Printf("[DB] one-by-one fallback: ok=%d fail=%d", ok, fail)
}

// ── Worker pool ───────────────────────────────────────────────────────────────

type PoolConfig struct {
	KafkaBootstrap string
	GroupID        string
	Topics         []string
	Workers        int
	DBPool         *pgxpool.Pool
	AlertCh        chan<- Alert
	OnReading      func(SensorReading) // callback for broadcasting readings
}

type Pool struct {
	cfg      PoolConfig
	jobCh    chan *kafka.Message
	writer   *batchWriter
	wg       sync.WaitGroup
	cooldown *alertCooldownTracker

	// farmNames caches farm_id → name so alerts carry a human-readable label.
	// Populated lazily on first alert; refreshed if a lookup misses.
	farmNamesMu sync.RWMutex
	farmNames   map[string]string
}

func NewPool(cfg PoolConfig) *Pool {
	return &Pool{
		cfg:       cfg,
		jobCh:     make(chan *kafka.Message, cfg.Workers*4),
		writer:    newBatchWriter(cfg.DBPool),
		cooldown:  newCooldownTracker(),
		farmNames: make(map[string]string),
	}
}

// farmName returns the human-readable name for a farm ID.
// It checks the in-memory cache first, then queries the DB once on a miss.
func (p *Pool) farmName(farmID string) string {
	p.farmNamesMu.RLock()
	name, ok := p.farmNames[farmID]
	p.farmNamesMu.RUnlock()
	if ok {
		return name
	}

	// Cache miss — query DB
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var n string
	err := p.cfg.DBPool.QueryRow(ctx,
		`SELECT COALESCE(name, id) FROM farms WHERE id = $1`, farmID).Scan(&n)
	if err != nil || n == "" {
		n = farmID // fallback to ID if DB unreachable
	}

	p.farmNamesMu.Lock()
	p.farmNames[farmID] = n
	p.farmNamesMu.Unlock()
	return n
}

func (p *Pool) Run(ctx context.Context) error {
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":    p.cfg.KafkaBootstrap,
		"group.id":             p.cfg.GroupID,
		"auto.offset.reset":    "latest",
		"enable.auto.commit":   false,
		"session.timeout.ms":   30000,
		"heartbeat.interval.ms": 3000,
	})
	if err != nil {
		return fmt.Errorf("kafka consumer: %w", err)
	}
	defer consumer.Close()

	if err := consumer.SubscribeTopics(p.cfg.Topics, nil); err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}

	for i := 0; i < p.cfg.Workers; i++ {
		p.wg.Add(1)
		go p.worker(i)
	}

	log.Printf("[POOL] started %d workers, consuming topics: %v", p.cfg.Workers, p.cfg.Topics)

	for {
		select {
		case <-ctx.Done():
			close(p.jobCh)
			p.wg.Wait()
			p.writer.flush()
			log.Println("[POOL] shutdown complete")
			return nil
		default:
			msg, err := consumer.ReadMessage(200 * time.Millisecond)
			if err != nil {
				if kafkaErr, ok := err.(kafka.Error); ok && kafkaErr.Code() != kafka.ErrTimedOut {
					log.Printf("[WARN] kafka read: %v", err)
				}
				continue
			}
			select {
			case p.jobCh <- msg:
			default:
				log.Printf("[WARN] worker pool saturated, dropping msg")
			}
			consumer.CommitMessage(msg)
		}
	}
}

func (p *Pool) worker(id int) {
	defer p.wg.Done()
	for msg := range p.jobCh {
		topic := *msg.TopicPartition.Topic
		switch topic {
		case "sensor-readings":
			p.handleSensorReading(msg.Value)
		case "weather-events":
			p.handleWeatherEvent(msg.Value)
		}
	}
}

func (p *Pool) handleSensorReading(raw []byte) {
	var r SensorReading
	if err := json.Unmarshal(raw, &r); err != nil {
		log.Printf("[WARN] bad sensor payload: %v | raw: %s", err, string(raw[:min(len(raw), 120)]))
		return
	}

	// Broadcast to WebSocket clients
	if p.cfg.OnReading != nil {
		p.cfg.OnReading(r)
	}

	for _, alert := range evaluateRules(r, p.cooldown) {
		// Attach human-readable farm name
		alert.FarmName = p.farmName(alert.FarmID)
		log.Printf("[ALERT] %s (%s) — %s %s (%.2f vs %.2f)",
			alert.FarmName, alert.FarmID, alert.Level, alert.Rule, alert.Value, alert.Threshold)

		// Persist to DB so the frontend can load recent alerts on page load
		p.persistAlert(alert)

		select {
		case p.cfg.AlertCh <- alert:
		default:
		}
	}

	p.writer.add(r)
}

// persistAlert writes the alert to the alerts table so it survives page reloads.
func (p *Pool) persistAlert(a Alert) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := p.cfg.DBPool.Exec(ctx, `
		INSERT INTO alerts (farm_id, time, level, rule, value, threshold)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, a.FarmID, a.Timestamp, string(a.Level), a.Rule, a.Value, a.Threshold)
	if err != nil {
		log.Printf("[WARN] failed to persist alert farm=%s rule=%s: %v", a.FarmID, a.Rule, err)
	}
}

func (p *Pool) handleWeatherEvent(raw []byte) {
	var w WeatherEvent
	if err := json.Unmarshal(raw, &w); err != nil {
		log.Printf("[WARN] bad weather payload: %v", err)
		return
	}
	if w.Condition == "storm" || w.RainfallMM > 50 {
		ts, _ := time.Parse(time.RFC3339Nano, w.Timestamp)
		if !p.cooldown.allow(w.FarmID, "severe_weather") {
			return
		}
		alert := Alert{
			FarmID:    w.FarmID,
			FarmName:  p.farmName(w.FarmID),
			Timestamp: ts,
			Level:     AlertWarning,
			Rule:      "severe_weather",
			Value:     w.RainfallMM,
			Threshold: 50,
		}
		select {
		case p.cfg.AlertCh <- alert:
		default:
		}
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
