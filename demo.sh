#!/usr/bin/env bash
set -euo pipefail
json='Content-Type: application/json'

id=$(curl -sf -H "$json" localhost:8081/orders \
  -d '{"customerEmail":"anna@example.com","destination":"Stockholm"}' \
  | sed -E 's/.*"parcelId":"([^"]+)".*/\1/')
echo "Created parcel $id"
sleep 3

scan() { curl -sf -H "$json" localhost:8082/scans -d "$1" > /dev/null; }
s1="{\"scanId\":\"$(cat /proc/sys/kernel/random/uuid 2>/dev/null || uuidgen)\",\"parcelId\":\"$id\",\"status\":\"PICKED_UP\",\"location\":\"Uppsala\"}"
scan "$s1"
scan "$s1"   # duplicate, ignored
sleep 1
scan "{\"parcelId\":\"$id\",\"status\":\"DELIVERED\",\"location\":\"Stockholm\"}"
sleep 1
# late scan: kept in history, status stays DELIVERED
scan "{\"parcelId\":\"$id\",\"status\":\"IN_TRANSIT\",\"location\":\"Marsta\",\"occurredAt\":\"2020-01-01T00:00:00Z\"}"
sleep 3

echo; curl -sf "localhost:8082/parcels/$id"
echo; curl -sf localhost:8084/stats; echo
