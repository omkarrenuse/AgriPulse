// AgriPulse — ML service API-key authentication
//
// All three ML microservices (yield_predictor, price_forecaster, anomaly_detector)
// share this module.  The Go backend injects the key as an HTTP header when
// proxying requests; the Python services verify it via FastAPI middleware.
//
// Key is read from the ML_API_KEY environment variable.
// If the variable is unset the services start but log a loud warning —
// this allows the dev stack to work without extra config while making it
// obvious that auth is disabled.

package mlauth

import "os"

const HeaderName = "X-ML-API-Key"

// Key returns the shared ML API key from the environment.
// Returns "" if not set (auth disabled — dev mode only).
func Key() string {
	return os.Getenv("ML_API_KEY")
}
