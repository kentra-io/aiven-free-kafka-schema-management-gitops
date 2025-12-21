import json
import subprocess
import urllib.request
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
        """Removes embedded credentials from URI to prevent urllib parsing errors."""
        parsed = urlparse(uri)
        return f"{parsed.scheme}://{parsed.hostname}:{parsed.port}"

    def _build_auth_header(self):
        auth_str = f"{self.user}:{self.password}"
        encoded = base64.b64encode(auth_str.encode("ascii")).decode("ascii")
        return f"Basic {encoded}"

    def publish(self, topic, payload):
        url = f"{self.base_url}/topics/{topic}"
        data = json.dumps(payload).encode("utf-8")
        
        print(f"Publishing to {url}...")
        self._log_request(url, payload)

        req = urllib.request.Request(url, data=data)
        req.add_header("Content-Type", "application/vnd.kafka.avro.v2+json")
        req.add_header("Authorization", self.auth_header)

        try:
            with urllib.request.urlopen(req) as response:
                print(f"Response Status: {response.getcode()}")
                print(f"Response Body: {response.read().decode('utf-8')}")
        except urllib.error.HTTPError as e:
            print(f"HTTP Error: {e.code} - {e.reason}")
            print(e.read().decode("utf-8"))
        except urllib.error.URLError as e:
            print(f"URL Error: {e.reason}")

    def _log_request(self, url, payload):
        print("\n--- Sending Request ---")
        print(f"URL: {url}")
        print(f"Headers: {{'Content-Type': 'application/vnd.kafka.avro.v2+json', 'Authorization': '[REDACTED]'}}")
        print(f"Payload: {json.dumps(payload, indent=2)}")
        print("-----------------------\n")

def get_terraform_outputs():
    try:
        tf_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "terraform")
        result = subprocess.run(["terraform", "output", "-json"], capture_output=True, text=True, check=True, cwd=tf_dir)
        return json.loads(result.stdout)
    except subprocess.CalledProcessError as e:
        print(f"Error fetching terraform outputs: {e}")
        exit(1)

def main():
    outputs = get_terraform_outputs()
    
    proxy = KafkaRestProxy(
        rest_uri=outputs["kafka_rest_uri"]["value"],
        user=outputs["service_username"]["value"],
        password=outputs["service_password"]["value"]
    )

    schema_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "terraform", "schemas", "product.avsc")
    with open(schema_path, "r") as f:
        schema = f.read()

    payload = {
        "value_schema": schema,
        "records": [
            {
                "value": {
                    "id": 101,
                    "name": "Time machine",
                    "price": 29.99
                }
            }
        ]
    }

    proxy.publish("product", payload)

if __name__ == "__main__":
    main()
