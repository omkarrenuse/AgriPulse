// AgriPulse — main entry point

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"

	"agripulse/internal/auth"
	"agripulse/internal/hub"
	"agripulse/internal/middleware"
	"agripulse/internal/mlauth"
	"agripulse/internal/worker"
)

func main() {
	// ── 0. Structured logger ───────────────────────────────────────────────
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// ── 1. Database pool ───────────────────────────────────────────────────
	dbURL := getEnv("DATABASE_URL", "postgres://agripulse:secret@localhost:5432/agripulse")
	dbPool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		log.Fatalf("DB pool: %v", err)
	}
	defer dbPool.Close()
	log.Println("[MAIN] database pool connected")

	// ── 2. Auth service ────────────────────────────────────────────────────
	authSvc := auth.NewService(dbPool)

	// ── 3. Alert channel + WebSocket hub ──────────────────────────────────
	alertCh := make(chan worker.Alert, 512)
	wsHub := hub.NewHub(alertCh)
	go wsHub.Run(ctx)
	log.Println("[MAIN] WebSocket hub started")

	// ── 4. Kafka worker pool ───────────────────────────────────────────────
	pool := worker.NewPool(worker.PoolConfig{
		KafkaBootstrap: getEnv("KAFKA_BOOTSTRAP", "localhost:9092"),
		GroupID:        "agripulse-worker",
		Topics:         []string{"sensor-readings", "weather-events"},
		Workers:        50,
		DBPool:         dbPool,
		AlertCh:        alertCh,
		OnReading:      wsHub.BroadcastReading,
	})
	go func() {
		if err := pool.Run(ctx); err != nil {
			log.Printf("[POOL] error: %v", err)
			cancel()
		}
	}()
	log.Println("[MAIN] worker pool started")

	// ── 5. HTTP server ─────────────────────────────────────────────────────
	r := setupRouter(wsHub, dbPool, authSvc)
	srv := &http.Server{
		Addr:         ":" + getEnv("PORT", "8080"),
		Handler:      r,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}
	go func() {
		log.Printf("[MAIN] HTTP server listening on %s", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server: %v", err)
		}
	}()

	// ── 6. Graceful shutdown ───────────────────────────────────────────────
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("[MAIN] shutting down...")
	cancel()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()
	srv.Shutdown(shutdownCtx)
	log.Println("[MAIN] goodbye.")
}

func setupRouter(wsHub *hub.Hub, db *pgxpool.Pool, authSvc *auth.Service) *gin.Engine {
	r := gin.New()

	// ── Global middleware (order matters) ──────────────────────────────────
	// 1. Recovery — catch panics before anything else logs them
	r.Use(gin.Recovery())

	// 2. CORS — must handle OPTIONS before auth/logging touch the request
	r.Use(func(c *gin.Context) {
		origin := c.GetHeader("Origin")
		if origin == "" {
			origin = "*"
		}
		c.Header("Access-Control-Allow-Origin", origin)
		c.Header("Access-Control-Allow-Credentials", "true")
		c.Header("Access-Control-Allow-Headers", "Content-Type, Authorization")
		c.Header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(204)
			return
		}
		c.Next()
	})

	// 3. Structured request logger (replaces gin.Logger())
	r.Use(middleware.RequestLogger())

	// ── Public routes (no auth) ────────────────────────────────────────────
	r.GET("/api/v1/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"status":  "ok",
			"clients": wsHub.ConnectedClients(),
			"time":    time.Now().UTC(),
		})
	})

	// POST /api/v1/auth/register
	r.POST("/api/v1/auth/register", func(c *gin.Context) {
		var req struct {
			Email    string    `json:"email"    binding:"required,email"`
			Name     string    `json:"name"     binding:"required"`
			Password string    `json:"password" binding:"required,min=8"`
			Role     auth.Role `json:"role"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		user, err := authSvc.Register(c.Request.Context(), req.Email, req.Name, req.Password, req.Role)
		if err != nil {
			c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusCreated, user)
	})

	// POST /api/v1/auth/login
	r.POST("/api/v1/auth/login", func(c *gin.Context) {
		var req struct {
			Email    string `json:"email"    binding:"required"`
			Password string `json:"password" binding:"required"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		token, user, err := authSvc.Login(c.Request.Context(), req.Email, req.Password)
		if err != nil {
			c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{
			"token": token,
			"user":  user,
		})
	})

	// ── Protected routes (JWT required) ───────────────────────────────────
	protected := r.Group("/", auth.RequireAuth())
	{
		// WebSocket — token passed as ?token=<jwt>
		protected.GET("/ws", func(c *gin.Context) {
			claims := auth.GetClaims(c)
			wsHub.ServeWS(c.Writer, c.Request, c.Query("farm_id"), claims.UserID, string(claims.Role))
		})

		api := protected.Group("/api/v1")

		// GET /api/v1/me — current user info
		api.GET("/me", func(c *gin.Context) {
			claims := auth.GetClaims(c)
			user, err := authSvc.GetUserByID(c.Request.Context(), claims.UserID)
			if err != nil {
				c.JSON(http.StatusNotFound, gin.H{"error": "user not found"})
				return
			}
			c.JSON(http.StatusOK, user)
		})

		// GET /api/v1/farms — list farms the user owns (admin + analyst see all)
		api.GET("/farms", func(c *gin.Context) {
			claims := auth.GetClaims(c)
			var rows interface{}
			var err error
			if claims.Role == auth.RoleAdmin || claims.Role == auth.RoleAnalyst {
				rows, err = listAllFarms(c.Request.Context(), db)
			} else {
				rows, err = listFarmsByOwner(c.Request.Context(), db, claims.UserID)
			}
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, rows)
		})

		// GET /api/v1/farms/:farm_id/weather — latest weather event from Airflow DAG
		api.GET("/farms/:farm_id/weather", middleware.ValidFarmID(), func(c *gin.Context) {
			farmID := c.Param("farm_id")
			if !canAccessFarm(c, db, farmID) {
				c.JSON(http.StatusForbidden, gin.H{"error": "access denied"})
				return
			}
			type WeatherRow struct {
				Time          time.Time  `json:"time"`
				Condition     string     `json:"condition"`
				Description   *string    `json:"description"`
				RainfallMM    float64    `json:"rainfall_mm"`
				WindKmh       float64    `json:"wind_kmh"`
				UVIndex       float64    `json:"uv_index"`
				FeelsLike     *float64   `json:"feels_like"`
				HumidityPct   *float64   `json:"humidity_pct"`
				PressureHpa   *float64   `json:"pressure_hpa"`
				CloudPct      *float64   `json:"cloud_pct"`
				VisibilityKm  *float64   `json:"visibility_km"`
			}
			row := db.QueryRow(c.Request.Context(), `
				SELECT time, condition, description, rainfall_mm, wind_kmh, uv_index,
				       feels_like, humidity_pct, pressure_hpa, cloud_pct, visibility_km
				FROM weather_events
				WHERE farm_id = $1
				ORDER BY time DESC
				LIMIT 1
			`, farmID)
			var w WeatherRow
			if err := row.Scan(
				&w.Time, &w.Condition, &w.Description,
				&w.RainfallMM, &w.WindKmh, &w.UVIndex,
				&w.FeelsLike, &w.HumidityPct, &w.PressureHpa,
				&w.CloudPct, &w.VisibilityKm,
			); err != nil {
				c.JSON(http.StatusOK, gin.H{"available": false})
				return
			}
			c.JSON(http.StatusOK, gin.H{
				"available":     true,
				"time":          w.Time.UTC().Format(time.RFC3339),
				"condition":     w.Condition,
				"description":   w.Description,
				"rainfall_mm":   w.RainfallMM,
				"wind_kmh":      w.WindKmh,
				"uv_index":      w.UVIndex,
				"feels_like":    w.FeelsLike,
				"humidity_pct":  w.HumidityPct,
				"pressure_hpa":  w.PressureHpa,
				"cloud_pct":     w.CloudPct,
				"visibility_km": w.VisibilityKm,
			})
		})

		// GET /api/v1/farms/:farm_id/alerts — recent alerts (last 24h, max 50)
		// Called on page load so the frontend has alerts even if it connected after they fired.
		api.GET("/farms/:farm_id/alerts", middleware.ValidFarmID(), func(c *gin.Context) {
			farmID := c.Param("farm_id")
			if !canAccessFarm(c, db, farmID) {
				c.JSON(http.StatusForbidden, gin.H{"error": "access denied"})
				return
			}
			rows, err := db.Query(c.Request.Context(), `
				SELECT
					a.farm_id,
					f.name        AS farm_name,
					a.time,
					a.level,
					a.rule,
					a.value,
					a.threshold
				FROM alerts a
				JOIN farms f ON f.id = a.farm_id
				WHERE a.farm_id = $1
				  AND a.time > now() - INTERVAL '24 hours'
				ORDER BY a.time DESC
				LIMIT 50
			`, farmID)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			defer rows.Close()

			type AlertRow struct {
				FarmID    string    `json:"FarmID"`
				FarmName  string    `json:"FarmName"`
				Timestamp time.Time `json:"Timestamp"`
				Level     string    `json:"Level"`
				Rule      string    `json:"Rule"`
				Value     float64   `json:"Value"`
				Threshold float64   `json:"Threshold"`
			}
			var alerts []AlertRow
			for rows.Next() {
				var a AlertRow
				rows.Scan(&a.FarmID, &a.FarmName, &a.Timestamp, &a.Level, &a.Rule, &a.Value, &a.Threshold)
				alerts = append(alerts, a)
			}
			if alerts == nil {
				alerts = []AlertRow{}
			}
			c.JSON(http.StatusOK, alerts)
		})

		// GET /api/v1/farms/:farm_id/latest
		api.GET("/farms/:farm_id/latest", middleware.ValidFarmID(), func(c *gin.Context) {
			farmID := c.Param("farm_id")
			if !canAccessFarm(c, db, farmID) {
				c.JSON(http.StatusForbidden, gin.H{"error": "access denied"})
				return
			}
			row := db.QueryRow(c.Request.Context(), `
				SELECT farm_id, time, soil_moisture, temperature, humidity,
				       soil_ph, soil_temp, light_lux, anomaly
				FROM sensor_readings
				WHERE farm_id = $1
				ORDER BY time DESC LIMIT 1
			`, farmID)
			var r worker.SensorReading
			var ts time.Time
			if err := row.Scan(&r.FarmID, &ts, &r.SoilMoisture, &r.Temperature,
				&r.Humidity, &r.SoilPH, &r.SoilTemp, &r.LightLux, &r.Anomaly); err != nil {
				c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
				return
			}
			r.Timestamp = ts.UTC().Format(time.RFC3339Nano)
			c.JSON(http.StatusOK, r)
		})

		// GET /api/v1/farms/:farm_id/history
		api.GET("/farms/:farm_id/history", middleware.ValidFarmID(), middleware.ParseHoursQuery(1, 168), func(c *gin.Context) {
			farmID := c.Param("farm_id")
			if !canAccessFarm(c, db, farmID) {
				c.JSON(http.StatusForbidden, gin.H{"error": "access denied"})
				return
			}
			hours := c.MustGet("hours_int").(int)
			rows, err := db.Query(c.Request.Context(), `
				SELECT time_bucket('15 minutes', time) AS bucket,
				       avg(soil_moisture), avg(temperature), avg(humidity)
				FROM sensor_readings
				WHERE farm_id = $1
				  AND time > now() - make_interval(hours => $2)
				GROUP BY bucket ORDER BY bucket DESC
			`, farmID, hours)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			defer rows.Close()
			type BucketRow struct {
				Bucket       time.Time `json:"bucket"`
				SoilMoisture float64   `json:"soil_moisture"`
				Temperature  float64   `json:"temperature"`
				Humidity     float64   `json:"humidity"`
			}
			var result []BucketRow
			for rows.Next() {
				var b BucketRow
				rows.Scan(&b.Bucket, &b.SoilMoisture, &b.Temperature, &b.Humidity)
				result = append(result, b)
			}
			c.JSON(http.StatusOK, gin.H{"farm_id": farmID, "buckets": result})
		})

		// ── ML proxy endpoints ─────────────────────────────────────────────

		// POST /api/v1/farms/:farm_id/yield-forecast
		// Proxies to yield_predictor service
		api.POST("/farms/:farm_id/yield-forecast", middleware.ValidFarmID(), func(c *gin.Context) {
			farmID := c.Param("farm_id")
			if !canAccessFarm(c, db, farmID) {
				c.JSON(http.StatusForbidden, gin.H{"error": "access denied"})
				return
			}
			proxyML(c, getEnv("YIELD_PREDICTOR_URL", "http://localhost:8001"),
				"/predict", map[string]string{"farm_id": farmID})
		})

		// POST /api/v1/ml/price-forecast
		// Proxies to price_forecaster service
		api.POST("/ml/price-forecast", func(c *gin.Context) {
			var body struct {
				Commodity string `json:"commodity" binding:"required"`
				Market    string `json:"market"`
				Days      int    `json:"days"`
			}
			if !middleware.BindJSON(c, &body) {
				return
			}
			if msg := middleware.ValidateCommodity(body.Commodity); msg != "" {
				c.JSON(http.StatusBadRequest, gin.H{"error": msg})
				return
			}
			if body.Days < 0 || body.Days > 30 {
				c.JSON(http.StatusBadRequest, gin.H{"error": "days must be between 1 and 30"})
				return
			}
			proxyMLRaw(c, getEnv("PRICE_FORECASTER_URL", "http://localhost:8002"), "/forecast", body)
		})

		// POST /api/v1/farms/:farm_id/anomalies
		// Proxies to anomaly_detector service
		api.POST("/farms/:farm_id/anomalies", middleware.ValidFarmID(), middleware.ParseHoursQuery(1, 168), func(c *gin.Context) {
			farmID := c.Param("farm_id")
			if !canAccessFarm(c, db, farmID) {
				c.JSON(http.StatusForbidden, gin.H{"error": "access denied"})
				return
			}
			hours := c.MustGet("hours_int").(int)
			proxyML(c, getEnv("ANOMALY_DETECTOR_URL", "http://localhost:8003"),
				"/detect", map[string]interface{}{"farm_id": farmID, "hours": hours})
		})

		// GET /api/v1/ml/health — check all ML services
		api.GET("/ml/health", func(c *gin.Context) {
			type svcStatus struct {
				Service string `json:"service"`
				URL     string `json:"url"`
				Status  string `json:"status"`
			}
			services := []struct{ name, envKey, defaultURL string }{
				{"yield_predictor", "YIELD_PREDICTOR_URL", "http://localhost:8001"},
				{"price_forecaster", "PRICE_FORECASTER_URL", "http://localhost:8002"},
				{"anomaly_detector", "ANOMALY_DETECTOR_URL", "http://localhost:8003"},
			}
			results := make([]svcStatus, 0, len(services))
			client := &http.Client{Timeout: 3 * time.Second}
			for _, svc := range services {
				url := getEnv(svc.envKey, svc.defaultURL)
				status := "unreachable"
				if resp, err := client.Get(url + "/health"); err == nil {
					resp.Body.Close()
					if resp.StatusCode == 200 {
						status = "ok"
					}
				}
				results = append(results, svcStatus{Service: svc.name, URL: url, Status: status})
			}
			c.JSON(http.StatusOK, gin.H{"ml_services": results})
		})

		// Admin-only: GET /api/v1/admin/users
		api.GET("/admin/users", auth.RequireRole(auth.RoleAdmin), func(c *gin.Context) {
			rows, err := db.Query(c.Request.Context(),
				`SELECT id, email, name, role, created_at FROM users ORDER BY created_at DESC`)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			defer rows.Close()
			type UserRow struct {
				ID        string    `json:"id"`
				Email     string    `json:"email"`
				Name      string    `json:"name"`
				Role      string    `json:"role"`
				CreatedAt time.Time `json:"created_at"`
			}
			var users []UserRow
			for rows.Next() {
				var u UserRow
				rows.Scan(&u.ID, &u.Email, &u.Name, &u.Role, &u.CreatedAt)
				users = append(users, u)
			}
			c.JSON(http.StatusOK, users)
		})

		// Admin-only: POST /api/v1/admin/farms — create a new farm
		api.POST("/admin/farms", auth.RequireRole(auth.RoleAdmin), func(c *gin.Context) {
			var req struct {
				ID      string  `json:"id"      binding:"required"`
				Name    string  `json:"name"    binding:"required"`
				Crop    string  `json:"crop"    binding:"required"`
				Region  string  `json:"region"  binding:"required"`
				AreaHa  float64 `json:"area_ha"`
				OwnerID *string `json:"owner_id"`
			}
			if err := c.ShouldBindJSON(&req); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			_, err := db.Exec(c.Request.Context(), `
				INSERT INTO farms (id, name, crop, region, area_ha, owner_id)
				VALUES ($1, $2, $3, $4, $5, $6)
			`, req.ID, req.Name, req.Crop, req.Region, req.AreaHa, req.OwnerID)
			if err != nil {
				c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusCreated, gin.H{"id": req.ID, "name": req.Name, "crop": req.Crop, "region": req.Region})
		})

		// Admin-only: PUT /api/v1/admin/farms/:farm_id — update farm
		api.PUT("/admin/farms/:farm_id", auth.RequireRole(auth.RoleAdmin), func(c *gin.Context) {
			farmID := c.Param("farm_id")
			var req struct {
				Name    string  `json:"name"`
				Crop    string  `json:"crop"`
				Region  string  `json:"region"`
				AreaHa  float64 `json:"area_ha"`
				OwnerID *string `json:"owner_id"`
			}
			if err := c.ShouldBindJSON(&req); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			tag, err := db.Exec(c.Request.Context(), `
				UPDATE farms SET name=$1, crop=$2, region=$3, area_ha=$4, owner_id=$5
				WHERE id=$6
			`, req.Name, req.Crop, req.Region, req.AreaHa, req.OwnerID, farmID)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			if tag.RowsAffected() == 0 {
				c.JSON(http.StatusNotFound, gin.H{"error": "farm not found"})
				return
			}
			c.JSON(http.StatusOK, gin.H{"id": farmID, "updated": true})
		})

		// Admin-only: DELETE /api/v1/admin/farms/:farm_id
		api.DELETE("/admin/farms/:farm_id", auth.RequireRole(auth.RoleAdmin), func(c *gin.Context) {
			farmID := c.Param("farm_id")
			tag, err := db.Exec(c.Request.Context(),
				`DELETE FROM farms WHERE id=$1`, farmID)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			if tag.RowsAffected() == 0 {
				c.JSON(http.StatusNotFound, gin.H{"error": "farm not found"})
				return
			}
			c.JSON(http.StatusOK, gin.H{"deleted": farmID})
		})

		// Admin-only: PUT /api/v1/admin/users/:user_id/assign-farm
		api.PUT("/admin/users/:user_id/assign-farm", auth.RequireRole(auth.RoleAdmin), func(c *gin.Context) {
			userID := c.Param("user_id")
			var req struct {
				FarmIDs []string `json:"farm_ids" binding:"required"`
			}
			if err := c.ShouldBindJSON(&req); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			// Clear existing assignments for this user then reassign
			_, err := db.Exec(c.Request.Context(),
				`UPDATE farms SET owner_id=NULL WHERE owner_id=$1`, userID)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			for _, fid := range req.FarmIDs {
				db.Exec(c.Request.Context(),
					`UPDATE farms SET owner_id=$1 WHERE id=$2`, userID, fid)
			}
			c.JSON(http.StatusOK, gin.H{"user_id": userID, "assigned": req.FarmIDs})
		})
	}

	return r
}

// ── DB helpers ─────────────────────────────────────────────────────────────────

type FarmRow struct {
	ID      string  `json:"id"`
	Name    string  `json:"name"`
	Crop    string  `json:"crop"`
	Region  string  `json:"region"`
	OwnerID *string `json:"owner_id"`
}

func listAllFarms(ctx context.Context, db *pgxpool.Pool) ([]FarmRow, error) {
	return queryFarms(ctx, db, `SELECT id, name, crop, region, owner_id::text FROM farms ORDER BY id`)
}

func listFarmsByOwner(ctx context.Context, db *pgxpool.Pool, ownerID string) ([]FarmRow, error) {
	return queryFarms(ctx, db,
		`SELECT id, name, crop, region, owner_id::text FROM farms WHERE owner_id = $1 ORDER BY id`, ownerID)
}

func queryFarms(ctx context.Context, db *pgxpool.Pool, query string, args ...interface{}) ([]FarmRow, error) {
	rows, err := db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var farms []FarmRow
	for rows.Next() {
		var f FarmRow
		rows.Scan(&f.ID, &f.Name, &f.Crop, &f.Region, &f.OwnerID)
		farms = append(farms, f)
	}
	return farms, nil
}
// canAccessFarm returns true if the user owns the farm, is an admin, or is an analyst.
func canAccessFarm(c *gin.Context, db *pgxpool.Pool, farmID string) bool {
	claims := auth.GetClaims(c)
	if claims == nil {
		return false
	}
	// Admin and analyst see all farms
	if claims.Role == auth.RoleAdmin || claims.Role == auth.RoleAnalyst {
		return true
	}
	var ownerID string
	err := db.QueryRow(c.Request.Context(),
		`SELECT COALESCE(owner_id::text, '') FROM farms WHERE id = $1`, farmID).Scan(&ownerID)
	if err != nil {
		return false
	}
	// If farm has no owner yet, allow any authenticated user (dev convenience)
	if ownerID == "" {
		return true
	}
	return ownerID == claims.UserID
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// ── ML proxy helpers ───────────────────────────────────────────────────────────

// proxyML sends a JSON POST to a downstream ML service and streams the response back.
// body is marshalled to JSON automatically.
func proxyML(c *gin.Context, baseURL, path string, body interface{}) {
	proxyMLRaw(c, baseURL, path, body)
}

func proxyMLRaw(c *gin.Context, baseURL, path string, body interface{}) {
	payload, err := json.Marshal(body)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to marshal request"})
		return
	}

	client := &http.Client{Timeout: 30 * time.Second}
	url := fmt.Sprintf("%s%s", baseURL, path)

	req, err := http.NewRequestWithContext(c.Request.Context(), http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to build ML request"})
		return
	}
	req.Header.Set("Content-Type", "application/json")

	// Forward the shared ML API key so the Python services can authenticate
	if key := mlauth.Key(); key != "" {
		req.Header.Set(mlauth.HeaderName, key)
	}

	resp, err := client.Do(req)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"error":   "ML service unavailable",
			"detail":  err.Error(),
			"service": baseURL,
		})
		return
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to read ML response"})
		return
	}

	c.Data(resp.StatusCode, "application/json", respBody)
}
