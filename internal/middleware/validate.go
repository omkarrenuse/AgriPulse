// AgriPulse — Input validation helpers
//
// Centralises common validation rules so handlers stay thin.
// Uses Gin's built-in binding (go-playground/validator) for struct validation,
// and adds domain-specific helpers for farm IDs, hours, etc.

package middleware

import (
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
)

// farmIDPattern matches FARM-001 … FARM-999 (the format used throughout the project)
var farmIDPattern = regexp.MustCompile(`^FARM-\d{3}$`)

// ValidFarmID checks the :farm_id path param and aborts with 400 if invalid.
func ValidFarmID() gin.HandlerFunc {
	return func(c *gin.Context) {
		id := c.Param("farm_id")
		if id == "" {
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "farm_id is required"})
			return
		}
		if !farmIDPattern.MatchString(strings.ToUpper(id)) {
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
				"error": fmt.Sprintf("invalid farm_id %q — expected format FARM-NNN", id),
			})
			return
		}
		c.Next()
	}
}

// ParseHoursQuery reads the ?hours= query param, validates it is an integer
// in [min, max], and stores the parsed value under key "hours_int".
// Aborts with 400 on invalid input.
func ParseHoursQuery(min, max int) gin.HandlerFunc {
	return func(c *gin.Context) {
		raw := c.DefaultQuery("hours", "24")
		h, err := strconv.Atoi(raw)
		if err != nil || h < min || h > max {
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
				"error": fmt.Sprintf("hours must be an integer between %d and %d", min, max),
			})
			return
		}
		c.Set("hours_int", h)
		c.Next()
	}
}

// BindJSON is a thin wrapper that returns a consistent 400 error body.
// Use instead of c.ShouldBindJSON directly when you want uniform error format.
func BindJSON(c *gin.Context, dst interface{}) bool {
	if err := c.ShouldBindJSON(dst); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return false
	}
	return true
}

// ValidCommodity checks that the commodity name is one of the known values.
var knownCommodities = map[string]bool{
	"wheat": true, "rice": true, "cotton": true,
	"sugarcane": true, "maize": true, "soybean": true,
	"onion": true, "tomato": true,
}

// ValidateCommodity returns an error string if the commodity is unknown, or "".
func ValidateCommodity(commodity string) string {
	if commodity == "" {
		return "commodity is required"
	}
	if !knownCommodities[strings.ToLower(commodity)] {
		return fmt.Sprintf("unknown commodity %q", commodity)
	}
	return ""
}
