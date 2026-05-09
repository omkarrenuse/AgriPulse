#!/usr/bin/env bash
# AgriPulse — Phase 4 ML Services Integration Test Suite
# Tests all three ML microservices directly + via Go proxy
# Usage: bash scripts/test_ml_services.sh

set -uo pipefail

# ── Colours ───────────────────────────────────────────────────────────────────
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

PASS=0
FAIL=0
SKIP=0

pass() { echo -e "${GREEN}  ✅ PASS${NC} — $1"; ((PASS++)); }
fail() { echo -e "${RED}  ❌ FAIL${NC} — $1"; ((FAIL++)); }
skip() { echo -e "${YELLOW}  ⏭  SKIP${NC} — $1"; ((SKIP++)); }
section() { echo -e "\n${BLUE}━━━ $1 ━━━${NC}"; }

# ── Helpers ───────────────────────────────────────────────────────────────────
check_http() {
    local desc="$1" url="$2" method="$3" body="$4" expected_key="$5"
    local response
    if [ "$method" = "GET" ]; then
        response=$(curl -sf "$url" -H "Authorization: Bearer $TOKEN" 2>&1) || { fail "$desc (HTTP error)"; return; }
    else
        response=$(curl -sf -X POST "$url" \
            -H "Content-Type: application/json" \
            -H "Authorization: Bearer $TOKEN" \
            -d "$body" 2>&1) || { fail "$desc (HTTP error)"; return; }
    fi

    if echo "$response" | python3 -c "import sys,json; d=json.load(sys.stdin); assert '$expected_key' in d or any('$expected_key' in str(v) for v in d.values())" 2>/dev/null; then
        pass "$desc"
    else
        fail "$desc — response: $(echo $response | head -c 200)"
    fi
}

check_field() {
    local desc="$1" response="$2" field="$3"
    if echo "$response" | python3 -c "import sys,json; d=json.loads('''$response'''); assert '$field' in d" 2>/dev/null; then
        pass "$desc"
    else
        fail "$desc — missing field '$field'"
    fi
}

check_value() {
    local desc="$1" response="$2" expr="$3"
    if echo "$response" | python3 -c "import sys,json; d=json.load(sys.stdin); assert $expr" 2>/dev/null; then
        pass "$desc"
    else
        fail "$desc"
    fi
}

# ── Auth ──────────────────────────────────────────────────────────────────────
section "0. Prerequisites"

# Check all services are reachable
for port in 8001 8002 8003; do
    if curl -sf "http://localhost:$port/health" > /dev/null 2>&1; then
        pass "Port $port reachable"
    else
        fail "Port $port not reachable — is the service running?"
    fi
done

if curl -sf "http://localhost:8080/api/v1/health" > /dev/null 2>&1; then
    pass "Port 8080 reachable"
else
    fail "Port 8080 not reachable — run: go run main.go"
fi

# Get JWT token
LOGIN=$(curl -sf -X POST http://localhost:8080/api/v1/auth/login \
    -H "Content-Type: application/json" \
    -d '{"email":"admin@agripulse.com","password":"admin1234"}' 2>/dev/null) || LOGIN=""

TOKEN=$(echo "$LOGIN" | python3 -c "import sys,json; print(json.load(sys.stdin)['token'])" 2>/dev/null) || TOKEN=""

if [ -n "$TOKEN" ]; then
    pass "JWT token acquired"
else
    fail "JWT token — login failed. Register admin first:"
    echo "  curl -X POST http://localhost:8080/api/v1/auth/register -H 'Content-Type: application/json' -d '{\"email\":\"admin@agripulse.com\",\"name\":\"Admin\",\"password\":\"admin1234\",\"role\":\"admin\"}'"
fi

# ── Section 1: Health checks ──────────────────────────────────────────────────
section "1. Health Checks (direct)"

for svc_port in "yield_predictor:8001" "price_forecaster:8002" "anomaly_detector:8003"; do
    svc="${svc_port%%:*}"
    port="${svc_port##*:}"
    response=$(curl -sf "http://localhost:$port/health" 2>/dev/null)
    if echo "$response" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['status']=='ok' and d['service']=='$svc'" 2>/dev/null; then
        pass "$svc health endpoint"
    else
        fail "$svc health endpoint — got: $response"
    fi
done

# ── Section 2: Yield Predictor ────────────────────────────────────────────────
section "2. Yield Predictor (direct :8001)"

# Test 1: Valid farm
YIELD=$(curl -sf -X POST http://localhost:8001/predict \
    -H "Content-Type: application/json" \
    -d '{"farm_id":"FARM-001"}' 2>/dev/null)

if [ -n "$YIELD" ]; then
    echo "$YIELD" | python3 -c "import sys,json; d=json.load(sys.stdin); assert 'predicted_yield' in d" 2>/dev/null \
        && pass "FARM-001 prediction returns predicted_yield" \
        || fail "FARM-001 prediction missing predicted_yield"

    echo "$YIELD" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['predicted_yield'] > 0" 2>/dev/null \
        && pass "predicted_yield > 0" \
        || fail "predicted_yield is not positive"

    echo "$YIELD" | python3 -c "import sys,json; d=json.load(sys.stdin); assert 0 < d['yield_index'] < 3" 2>/dev/null \
        && pass "yield_index in plausible range (0–3)" \
        || fail "yield_index out of range"

    echo "$YIELD" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['confidence'] in ['high','medium','low']" 2>/dev/null \
        && pass "confidence is valid enum value" \
        || fail "confidence has unexpected value"

    echo "$YIELD" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['data_points'] >= 10" 2>/dev/null \
        && pass "data_points >= 10 (sufficient training data)" \
        || fail "insufficient data_points"

    echo "$YIELD" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['stress_score'] >= 0" 2>/dev/null \
        && pass "stress_score is non-negative" \
        || fail "stress_score is negative"
else
    fail "FARM-001 prediction returned empty response"
fi

# Test 2: Non-existent farm → 404
STATUS=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://localhost:8001/predict \
    -H "Content-Type: application/json" \
    -d '{"farm_id":"FARM-999"}')
[ "$STATUS" = "404" ] && pass "Non-existent farm returns 404" || fail "Non-existent farm returned $STATUS (expected 404)"

# Test 3: Multiple farms
for farm in FARM-002 FARM-003 FARM-005; do
    STATUS=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://localhost:8001/predict \
        -H "Content-Type: application/json" \
        -d "{\"farm_id\":\"$farm\"}")
    [ "$STATUS" = "200" ] && pass "$farm prediction returns 200" || fail "$farm prediction returned $STATUS"
done

# ── Section 3: Price Forecaster ───────────────────────────────────────────────
section "3. Price Forecaster (direct :8002)"

# Test 1: Wheat 7-day forecast
PRICE=$(curl -sf -X POST http://localhost:8002/forecast \
    -H "Content-Type: application/json" \
    -d '{"commodity":"wheat","days":7}' 2>/dev/null)

if [ -n "$PRICE" ]; then
    echo "$PRICE" | python3 -c "import sys,json; d=json.load(sys.stdin); assert len(d['forecast'])==7" 2>/dev/null \
        && pass "wheat forecast returns exactly 7 days" \
        || fail "wheat forecast day count wrong"

    echo "$PRICE" | python3 -c "import sys,json; d=json.load(sys.stdin); assert all(f['price_inr']>0 for f in d['forecast'])" 2>/dev/null \
        && pass "all forecast prices are positive" \
        || fail "some forecast prices are zero or negative"

    echo "$PRICE" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['trend'] in ['rising','falling','stable']" 2>/dev/null \
        && pass "trend is valid enum value" \
        || fail "trend has unexpected value"

    echo "$PRICE" | python3 -c "import sys,json; d=json.load(sys.stdin); assert all(f['lower_bound']<=f['price_inr']<=f['upper_bound'] for f in d['forecast'])" 2>/dev/null \
        && pass "confidence intervals are consistent (lower ≤ price ≤ upper)" \
        || fail "confidence interval ordering violated"

    echo "$PRICE" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['unit']=='₹/quintal'" 2>/dev/null \
        && pass "unit is ₹/quintal" \
        || fail "unit field incorrect"
else
    fail "wheat forecast returned empty response"
fi

# Test 2: Multiple commodities
for commodity in rice maize soybean; do
    STATUS=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://localhost:8002/forecast \
        -H "Content-Type: application/json" \
        -d "{\"commodity\":\"$commodity\",\"days\":3}")
    [ "$STATUS" = "200" ] && pass "$commodity forecast returns 200" || fail "$commodity forecast returned $STATUS"
done

# Test 3: days=1 edge case
STATUS=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://localhost:8002/forecast \
    -H "Content-Type: application/json" \
    -d '{"commodity":"wheat","days":1}')
[ "$STATUS" = "200" ] && pass "days=1 edge case returns 200" || fail "days=1 returned $STATUS"

# Test 4: days=0 → 400
STATUS=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://localhost:8002/forecast \
    -H "Content-Type: application/json" \
    -d '{"commodity":"wheat","days":0}')
[ "$STATUS" = "400" ] && pass "days=0 returns 400 validation error" || fail "days=0 returned $STATUS (expected 400)"

# Test 5: /commodities endpoint
COMM=$(curl -sf http://localhost:8002/commodities 2>/dev/null)
echo "$COMM" | python3 -c "import sys,json; d=json.load(sys.stdin); assert len(d['commodities'])>0" 2>/dev/null \
    && pass "/commodities returns non-empty list" \
    || fail "/commodities returned empty or failed"

# ── Section 4: Anomaly Detector ───────────────────────────────────────────────
section "4. Anomaly Detector (direct :8003)"

# Test 1: FARM-001 last 24h
ANOMALY=$(curl -sf -X POST http://localhost:8003/detect \
    -H "Content-Type: application/json" \
    -d '{"farm_id":"FARM-001","hours":24}' 2>/dev/null)

if [ -n "$ANOMALY" ]; then
    echo "$ANOMALY" | python3 -c "import sys,json; d=json.load(sys.stdin); assert 'total_readings' in d" 2>/dev/null \
        && pass "FARM-001 detection returns total_readings" \
        || fail "FARM-001 detection missing total_readings"

    echo "$ANOMALY" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['total_readings'] > 0" 2>/dev/null \
        && pass "total_readings > 0 (simulator is running)" \
        || fail "total_readings is 0 — is the simulator running?"

    echo "$ANOMALY" | python3 -c "import sys,json; d=json.load(sys.stdin); assert 0 <= d['anomaly_rate'] <= 1" 2>/dev/null \
        && pass "anomaly_rate is between 0 and 1" \
        || fail "anomaly_rate out of range"

    echo "$ANOMALY" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['severity'] in ['normal','warning','critical']" 2>/dev/null \
        && pass "severity is valid enum value" \
        || fail "severity has unexpected value"

    echo "$ANOMALY" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['anomaly_count'] == len(d['anomalies'])" 2>/dev/null \
        && pass "anomaly_count matches length of anomalies array" \
        || fail "anomaly_count mismatch"

    echo "$ANOMALY" | python3 -c "
import sys,json
d=json.load(sys.stdin)
for a in d['anomalies']:
    assert 'time' in a and 'reasons' in a and len(a['reasons'])>0, f'anomaly missing fields: {a}'
print('ok')" 2>/dev/null \
        && pass "all anomalies have time and reasons fields" \
        || fail "some anomalies missing required fields"
else
    fail "FARM-001 anomaly detection returned empty — is simulator running?"
fi

# Test 2: hours validation
STATUS=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://localhost:8003/detect \
    -H "Content-Type: application/json" \
    -d '{"farm_id":"FARM-001","hours":0}')
[ "$STATUS" = "400" ] && pass "hours=0 returns 400 validation error" || fail "hours=0 returned $STATUS (expected 400)"

STATUS=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://localhost:8003/detect \
    -H "Content-Type: application/json" \
    -d '{"farm_id":"FARM-001","hours":200}')
[ "$STATUS" = "400" ] && pass "hours=200 returns 400 validation error" || fail "hours=200 returned $STATUS (expected 400)"

# Test 3: Non-existent farm → 422
STATUS=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://localhost:8003/detect \
    -H "Content-Type: application/json" \
    -d '{"farm_id":"FARM-999","hours":24}')
[ "$STATUS" = "422" ] && pass "Non-existent farm returns 422" || fail "Non-existent farm returned $STATUS (expected 422)"

# ── Section 5: Go Proxy Endpoints ─────────────────────────────────────────────
section "5. Go Proxy Endpoints (:8080)"

# Test 1: ML health via Go
ML_HEALTH=$(curl -sf http://localhost:8080/api/v1/ml/health \
    -H "Authorization: Bearer $TOKEN" 2>/dev/null)
echo "$ML_HEALTH" | python3 -c "
import sys,json
d=json.load(sys.stdin)
svcs = {s['service']:s['status'] for s in d['ml_services']}
assert svcs.get('yield_predictor')=='ok', 'yield_predictor not ok'
assert svcs.get('price_forecaster')=='ok', 'price_forecaster not ok'
assert svcs.get('anomaly_detector')=='ok', 'anomaly_detector not ok'
" 2>/dev/null \
    && pass "Go /ml/health shows all 3 services ok" \
    || fail "Go /ml/health — one or more services not ok: $ML_HEALTH"

# Test 2: Yield forecast via Go proxy
PROXY_YIELD=$(curl -sf -X POST http://localhost:8080/api/v1/farms/FARM-001/yield-forecast \
    -H "Authorization: Bearer $TOKEN" 2>/dev/null)
echo "$PROXY_YIELD" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['farm_id']=='FARM-001'" 2>/dev/null \
    && pass "Go proxy /farms/FARM-001/yield-forecast returns correct farm_id" \
    || fail "Go proxy yield-forecast failed: $PROXY_YIELD"

# Test 3: Anomaly detection via Go proxy
PROXY_ANOMALY=$(curl -sf -X POST "http://localhost:8080/api/v1/farms/FARM-001/anomalies?hours=24" \
    -H "Authorization: Bearer $TOKEN" 2>/dev/null)
echo "$PROXY_ANOMALY" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['farm_id']=='FARM-001'" 2>/dev/null \
    && pass "Go proxy /farms/FARM-001/anomalies returns correct farm_id" \
    || fail "Go proxy anomalies failed: $PROXY_ANOMALY"

# Test 4: Price forecast via Go proxy
PROXY_PRICE=$(curl -sf -X POST http://localhost:8080/api/v1/ml/price-forecast \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer $TOKEN" \
    -d '{"commodity":"wheat","days":7}' 2>/dev/null)
echo "$PROXY_PRICE" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['commodity']=='wheat'" 2>/dev/null \
    && pass "Go proxy /ml/price-forecast returns correct commodity" \
    || fail "Go proxy price-forecast failed: $PROXY_PRICE"

# Test 5: Auth enforcement — no token → 401
STATUS=$(curl -s -o /dev/null -w "%{http_code}" -X POST \
    http://localhost:8080/api/v1/farms/FARM-001/yield-forecast)
[ "$STATUS" = "401" ] && pass "Unauthenticated request returns 401" || fail "Unauthenticated request returned $STATUS (expected 401)"

# Test 6: RBAC — farmer can only see own farms
FARMER_REG=$(curl -sf -X POST http://localhost:8080/api/v1/auth/register \
    -H "Content-Type: application/json" \
    -d '{"email":"test_farmer@agripulse.com","name":"Test Farmer","password":"farmer1234","role":"farmer"}' 2>/dev/null || echo '{}')
FARMER_TOKEN=$(curl -sf -X POST http://localhost:8080/api/v1/auth/login \
    -H "Content-Type: application/json" \
    -d '{"email":"test_farmer@agripulse.com","password":"farmer1234"}' 2>/dev/null | \
    python3 -c "import sys,json; print(json.load(sys.stdin).get('token',''))" 2>/dev/null)

if [ -n "$FARMER_TOKEN" ]; then
    STATUS=$(curl -s -o /dev/null -w "%{http_code}" -X POST \
        http://localhost:8080/api/v1/farms/FARM-001/yield-forecast \
        -H "Authorization: Bearer $FARMER_TOKEN")
    [ "$STATUS" = "403" ] && pass "Farmer without farm ownership gets 403" || fail "Farmer got $STATUS accessing unowned farm (expected 403)"
else
    skip "RBAC farmer test — could not get farmer token"
fi

# ── Summary ───────────────────────────────────────────────────────────────────
echo -e "\n${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "  Results: ${GREEN}$PASS passed${NC}  ${RED}$FAIL failed${NC}  ${YELLOW}$SKIP skipped${NC}"
TOTAL=$((PASS + FAIL + SKIP))
echo -e "  Total:   $TOTAL tests"
echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"

[ $FAIL -eq 0 ] && exit 0 || exit 1
