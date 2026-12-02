#!/usr/bin/env bash
# Smoke test API: spustí server se souborovým úložištěm, provede převody,
# zkontroluje zůstatky, server restartuje a ověří, že se stav obnovil
# z event logu. Potřebuje curl a jq.
set -euo pipefail

PORT=${PORT:-5080}
BASE="http://127.0.0.1:$PORT"
API_DLL=${API_DLL:-src/Bank.Api/bin/Release/net8.0/Bank.Api.dll}
DATA=$(mktemp -d)
PID=""

start() {
  dotnet "$API_DLL" --urls "$BASE" --data-dir "$DATA" >> "$DATA/api.log" 2>&1 &
  PID=$!
  for _ in $(seq 1 100); do
    if curl -fs "$BASE/health" > /dev/null; then return 0; fi
    sleep 0.2
  done
  echo "API did not start"; cat "$DATA/api.log"; exit 1
}

stop() {
  kill "$PID"
  wait "$PID" 2> /dev/null || true
}

trap 'kill "$PID" 2> /dev/null || true' EXIT

post() { curl -s -X POST "$BASE$1" -H 'Content-Type: application/json' -d "$2"; }
get() { curl -fs "$BASE$1"; }

check() {
  # check <popis> <hodnota> <očekávaná>; čísla se porovnávají numericky (749.5 = 749.50)
  if [ "$(jq -n --argjson a "$2" --argjson b "$3" '$a == $b')" != "true" ]; then
    echo "FAIL: $1: expected $3, got $2"; exit 1
  fi
  echo "ok: $1 = $2"
}

start
ALICE=$(post /accounts '{"owner":"Alice"}' | jq -r .id)
BOB=$(post /accounts '{"owner":"Bob"}' | jq -r .id)
post "/accounts/$ALICE/deposits" '{"amount":1000}' > /dev/null

TRANSFER=$(post /transfers "{\"from\":\"$ALICE\",\"to\":\"$BOB\",\"amount\":250.50}")
check "transfer status" "$(echo "$TRANSFER" | jq .status)" '"completed"'
check "Alice" "$(get "/accounts/$ALICE" | jq .balance)" 749.50
check "Bob" "$(get "/accounts/$BOB" | jq .balance)" 250.50

# Převod nad zůstatek selže a nic nezmění.
FAILED=$(post /transfers "{\"from\":\"$BOB\",\"to\":\"$ALICE\",\"amount\":999}")
check "overdraft transfer" "$(echo "$FAILED" | jq .status)" '"failed"'

# Převod na zmrazený účet se kompenzuje – peníze se vrátí.
post "/accounts/$BOB/freeze" '{"reason":"audit"}' > /dev/null
COMPENSATED=$(post /transfers "{\"from\":\"$ALICE\",\"to\":\"$BOB\",\"amount\":100}")
check "transfer to a frozen account" "$(echo "$COMPENSATED" | jq .status)" '"compensated"'
check "Alice after compensation" "$(get "/accounts/$ALICE" | jq .balance)" 749.50
check "total money" "$(get /accounts | jq .total)" 1000

# Restart: stav se musí složit z accounts.jsonl.
stop
start
check "Alice after restart" "$(get "/accounts/$ALICE" | jq .balance)" 749.50
check "Bob after restart" "$(get "/accounts/$BOB" | jq .balance)" 250.50
check "history after restart" "$(get "/accounts/$ALICE/history" | jq -c '[.entries[].kind]')" \
  '["opened","deposit","transfer_out","transfer_out","transfer_refund"]'
echo "commits in the event log: $(wc -l < "$DATA/accounts.jsonl")"
stop
echo "smoke test passed"
