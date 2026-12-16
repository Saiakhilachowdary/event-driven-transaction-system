#!/usr/bin/env bash
# End-to-end demo against `docker compose up`. Uses the seeded demo accounts.
set -euo pipefail
API=${API:-http://localhost:8080/api/v1}
KEY=$(uuidgen 2>/dev/null || date +%s%N)

echo "== Balances before"
curl -s "$API/accounts/ACC-1001"; echo
curl -s "$API/accounts/ACC-1002"; echo

echo "== Submit transfer of 75.00 from ACC-1001 to ACC-1002 (Idempotency-Key: $KEY)"
RESP=$(curl -s -X POST "$API/transfers" \
  -H "Content-Type: application/json" -H "Idempotency-Key: $KEY" \
  -d '{"fromAccount":"ACC-1001","toAccount":"ACC-1002","amount":75.00}')
echo "$RESP"
ID=$(echo "$RESP" | sed -E 's/.*"id":"([^"]+)".*/\1/')

echo "== Retry the SAME request (simulating a client timeout + retry)"
curl -s -i -X POST "$API/transfers" \
  -H "Content-Type: application/json" -H "Idempotency-Key: $KEY" \
  -d '{"fromAccount":"ACC-1001","toAccount":"ACC-1002","amount":75.00}' | grep -iE "^HTTP|Idempotent-Replayed"

sleep 2
echo "== Transfer status"
curl -s "$API/transfers/$ID"; echo

echo "== Balances after (moved once, not twice)"
curl -s "$API/accounts/ACC-1001"; echo
curl -s "$API/accounts/ACC-1002"; echo
