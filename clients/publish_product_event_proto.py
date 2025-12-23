import json
import subprocess
import urllib.request
import urllib.error
import base64
import os
from urllib.parse import urlparse
import time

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
        # Content-Type for Protobuf
        req.add_header("Content-Type", "application/vnd.kafka.protobuf.v2+json")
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

    registry_url_raw = outputs["schema_registry_uri"]["value"]
    parsed_reg = urlparse(registry_url_raw)
    
    # We can use the schema ID from Terraform output directly
    # product_event_proto_schema_id comes from restapi_object id attribute, which should be the integer ID.
    schema_id = int(outputs["product_event_proto_schema_id"]["value"])
    print(f"Using Schema ID from Terraform: {schema_id}")

    timestamp = int(time.time())

    # 1. Publish Created Event
    # Protobuf JSON mapping: field name 'created'
    created_payload = {
        "value_schema_id": schema_id,
        "records": [
            {
                "value": {
                    "created": {
                        "id": 301,
                        "name": f"Protobuf Laptop {timestamp}"
                    }
                }
            }
        ]
    }
    proxy.publish("product-event-proto", created_payload)

    # 2. Publish Deleted Event
    deleted_payload = {
        "value_schema_id": schema_id,
        "records": [
            {
                "value": {
                    "deleted": {
                        "id": 301
                    }
                }
            }
        ]
    }
    proxy.publish("product-event-proto", deleted_payload)

if __name__ == "__main__":
    main()
