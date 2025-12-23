import json
import subprocess
import urllib.request
import urllib.error
import base64
import os
from urllib.parse import urlparse

class KafkaRestProxy:
    def __init__(self, rest_uri, user, password):
        self.user = user
        self.password = password
        self.base_url = self._clean_url(rest_uri)
        self.auth_header = self._build_auth_header()

    def _clean_url(self, uri):
        parsed = urlparse(uri)
        return f"{parsed.scheme}://{parsed.hostname}:{parsed.port}"

    def _build_auth_header(self):
        auth_str = f"{self.user}:{self.password}"
        encoded = base64.b64encode(auth_str.encode("ascii")).decode("ascii")
        return f"Basic {encoded}"

    def publish(self, topic, payload):
        url = f"{self.base_url}/topics/{topic}"
        data = json.dumps(payload).encode("utf-8")
        
        print(f"\n--- Publishing to {topic} ---")
        req = urllib.request.Request(url, data=data)
        req.add_header("Content-Type", "application/vnd.kafka.avro.v2+json")
        req.add_header("Authorization", self.auth_header)

        try:
            with urllib.request.urlopen(req, timeout=10) as response:
                print(f"Status: {response.getcode()}")
                print(f"Body: {response.read().decode('utf-8')}")
        except urllib.error.HTTPError as e:
            print(f"HTTP Error: {e.code} - {e.read().decode('utf-8')}")
        except urllib.error.URLError as e:
            print(f"Connection Error: {e.reason}")

def get_terraform_outputs():
    tf_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "terraform")
    result = subprocess.run(["terraform", "output", "-json"], capture_output=True, text=True, check=True, cwd=tf_dir)
    return json.loads(result.stdout)

def main():
    outputs = get_terraform_outputs()
    proxy = KafkaRestProxy(
        rest_uri=outputs["kafka_rest_uri"]["value"],
        user=outputs["service_username"]["value"],
        password=outputs["service_password"]["value"]
    )

    raw_registry_url = outputs["schema_registry_uri"]["value"]
    subject = "product-event-value"
    
    # Clean the registry URL (remove embedded credentials)
    parsed_reg = urlparse(raw_registry_url)
    registry_url = f"{parsed_reg.scheme}://{parsed_reg.hostname}:{parsed_reg.port}"
    
    # Resolve the latest schema ID for the union subject from Schema Registry
    schema_id_url = f"{registry_url}/subjects/{subject}/versions/latest"
    print(f"Fetching global schema ID from {schema_id_url}...")
    
    req = urllib.request.Request(schema_id_url)
    req.add_header("Authorization", proxy.auth_header)
    
    try:
        with urllib.request.urlopen(req) as resp:
            schema_meta = json.loads(resp.read().decode('utf-8'))
            schema_id = schema_meta['id']
            print(f"Resolved Global Schema ID: {schema_id}")
    except Exception as e:
        print(f"Failed to resolve schema ID: {e}")
        return

    import time
    timestamp = int(time.time())

    # 1. Publish Created Event (Using Short Name)
    created_payload = {
        "value_schema_id": schema_id,
        "records": [
            {
                "value": {
                    "ProductCreated": {
                        "id": 201,
                        "name": f"Quantum Laptop {timestamp}"
                    }
                }
            }
        ]
    }
    proxy.publish("product-event", created_payload)

    # 2. Publish Deleted Event (Using Short Name)
    deleted_payload = {
        "value_schema_id": schema_id,
        "records": [
            {
                "value": {
                    "ProductDeleted": {
                        "id": 201
                    }
                }
            }
        ]
    }
    proxy.publish("product-event", deleted_payload)

if __name__ == "__main__":
    main()
