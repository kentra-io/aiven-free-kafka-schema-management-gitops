#!/bin/bash
set -e

# Helper to get json string output
get_output() {
  terraform output -json "$1" | python3 -c "import sys, json; print(json.load(sys.stdin))"
}

# Retrieve outputs
REST_URI=$(get_output kafka_rest_uri)
USER=$(terraform output -raw service_username)
PASS=$(terraform output -raw service_password) 

echo "Publishing msg to $REST_URI/topics/product..."

# Payload with embedded Avro schema
PAYLOAD='{
  "value_schema": "{\"type\": \"record\", \"name\": \"Product\", \"fields\": [{\"name\": \"id\", \"type\": \"int\"}, {\"name\": \"name\", \"type\": \"string\"}, {\"name\": \"price\", \"type\": \"double\"}]}",
  "records": [
    {
      "value": {
        "id": 101,
        "name": "Super Widget",
        "price": 29.99
      }
    }
  ]
}'

# Execute curl request
curl -s -X POST "$REST_URI/topics/product" \
  -H "Content-Type: application/vnd.kafka.avro.v2+json" \
  -u "$USER:$PASS" \
  -d "$PAYLOAD"

echo ""
