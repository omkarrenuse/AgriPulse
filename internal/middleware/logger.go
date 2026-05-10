// AgriPulse — Structured request logger middleware
//
// Logs every HTTP request with: method, path, status, latency, client IP,
// request ID, and user ID (from JWT claims if present).
// Uses a simple structured format compatible with log aggregators.

package middleware

import (
	"fmt"
	"log/slog"
	"math/rand"
	"time"

	"github.com/gin-gonic/gin"
)

const requestIDKey = "request_id"

// RequestLogger returns a Gin middleware that logs each request as a
// structured slog record and injects a unique request ID into the context.
func RequestLogger() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()

		// Generate a short random request ID (8 hex chars)
		reqID := fmt.Sprintf("%08x", rand.Uint32())
		c.Set(requestIDKey, reqID)
		c.Header("X-Request-ID", reqID)

		// Process request
		c.Next()

		latency := time.Since(start)
		status := c.Writer.Status()
		method := c.Request.Method
		path := c.Request.URL.Path
		if c.Request.URL.RawQuery != "" {
			path += "?" + c.Request.URL.RawQuery
		}
		clientIP := c.ClientIP()
		errMsg := c.Errors.ByType(gin.ErrorTypePrivate).String()

		// Pull user ID from JWT claims if auth middleware ran
		userID := "-"
		if uid, exists := c.Get("user_id"); exists {
			if s, ok := uid.(string); ok && s != "" {
				userID = s
			}
		}

		level := slog.LevelInfo
		if status >= 500 {
			level = slog.LevelError
		} else if status >= 400 {
			level = slog.LevelWarn
		}

		slog.Log(c.Request.Context(), level, "http",
			"request_id", reqID,
			"method", method,
			"path", path,
			"status", status,
			"latency_ms", latency.Milliseconds(),
			"client_ip", clientIP,
			"user_id", userID,
			"error", errMsg,
		)
	}
}

// GetRequestID retrieves the request ID injected by RequestLogger.
func GetRequestID(c *gin.Context) string {
	if v, exists := c.Get(requestIDKey); exists {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return "-"
}
