import base64
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from urllib.parse import urlparse

# --- Configuration ---
POLL_INTERVAL_SECONDS = 0.5
IDLE_SLEEP_SECONDS = 1.0
HTTP_TIMEOUT_SECONDS = 30

class KafkaRestConsumer:
    def __init__(self, rest_uri, user, password, topic="product-event"):
        self.user = user
        self.password = password
        self.group_id = "product-event-consumer-group"
        self.topic = topic
        self.base_api_url = self._clean_url(rest_uri)
        self.auth_header = self._build_auth_header()
        
        self.instance_id = None
        self.instance_base_url = None
        self.is_subscribed = False

    def _clean_url(self, uri):
        parsed = urlparse(uri)
        return f"{parsed.scheme}://{parsed.hostname}:{parsed.port}"

    def _build_auth_header(self):
        auth_str = f"{self.user}:{self.password}"
        encoded = base64.b64encode(auth_str.encode("ascii")).decode("ascii")
        return f"Basic {encoded}"

    def _request(self, method, url, data=None, content_type=None):
        body = json.dumps(data).encode("utf-8") if data else None
        req = urllib.request.Request(url, data=body, method=method)
        if content_type:
            req.add_header("Content-Type", content_type)
        req.add_header("Accept", "application/vnd.kafka.avro.v2+json")
        req.add_header("Authorization", self.auth_header)

        try:
            with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_SECONDS) as response:
                if response.status == 204:
                    return None
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            err_body = e.read().decode('utf-8')
            if e.code == 404:
                raise ConsumerInstanceNotFound(f"404: {err_body}")
            print(f"[HTTP {e.code}] {err_body}")
            raise
        except urllib.error.URLError as e:
            if isinstance(e.reason, socket.timeout) or "timed out" in str(e.reason).lower():
                # For long-polling, a timeout at the HTTP level is normal if no data is returned
                return []
            print(f"[Connection Error] {e.reason}")
            raise

    def ensure_instance(self):
        if self.instance_base_url and self.is_subscribed:
            return

        print(f"\n[System] Registering new consumer session in group '{self.group_id}'...")
        self.is_subscribed = False
        
        data = {
            "name": self.instance_id,
            "format": "avro",
            "auto.offset.reset": "earliest"
        }
        create_url = f"{self.base_api_url}/consumers/{self.group_id}"
        try:
            resp = self._request("POST", create_url, data, "application/vnd.kafka.v2+json")
            self.instance_base_url = resp["base_uri"]
            print(f"[System] Starting a consumer in group: {self.group_id}")

            sub_url = f"{self.instance_base_url}/subscription"
            self._request("POST", sub_url, {"topics": [self.topic]}, "application/vnd.kafka.v2+json")
            self.is_subscribed = True
            print(f"[System] Subscribed to '{self.topic}'. Ready to poll.\n")
        except Exception as e:
            print(f"[System] Setup failed: {e}. Retrying in 5s...")
            time.sleep(5)
            raise

    def poll(self):
        self.ensure_instance()
        records_url = f"{self.instance_base_url}/records"
        try:
            return self._request("GET", records_url)
        except ConsumerInstanceNotFound:
            print(f"[System] Consumer session {self.instance_id} expired. Resetting...")
            self.instance_base_url = None
            self.is_subscribed = False
            return []

    def cleanup(self):
        if self.instance_base_url:
            print(f"\n[System] Closing session {self.instance_id}...")
            try:
                self._request("DELETE", self.instance_base_url, content_type="application/vnd.kafka.v2+json")
                print("[System] Done.")
            except:
                pass

class ConsumerInstanceNotFound(Exception):
    pass

def get_terraform_outputs():
    tf_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "terraform")
    result = subprocess.run(["terraform", "output", "-json"], capture_output=True, text=True, check=True, cwd=tf_dir)
    return json.loads(result.stdout)

def main():
    outputs = get_terraform_outputs()
    consumer = KafkaRestConsumer(
        rest_uri=outputs["kafka_rest_uri"]["value"],
        user=outputs["service_username"]["value"],
        password=outputs["service_password"]["value"]
    )

    def signal_handler(sig, frame):
        consumer.cleanup()
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)

    print("--- Starting Product Event Consumer ---")
    
    while True:
        try:
            records = consumer.poll()
            if records:
                for record in records:
                    val = record.get('value')
                    partition = record.get('partition')
                    offset = record.get('offset')
                    
                    print(f"\n[{partition}:{offset}] Raw Value: {json.dumps(val)}")
                    
                    if isinstance(val, dict):
                        # The REST Proxy might flatten the union. 
                        # We identify the type based on unique fields if the wrapper is missing.
                        if "name" in val:
                            event_type = "ProductCreated"
                            event_data = val
                        elif "id" in val:
                            event_type = "ProductDeleted"
                            event_data = val
                        else:
                            # Try to see if it's still wrapped (just in case)
                            event_type = list(val.keys())[0]
                            event_data = val[event_type]
                        
                        print(f"[{partition}:{offset}] EVENT TYPE: {event_type}")
                        print(f"[{partition}:{offset}] DATA: {json.dumps(event_data, indent=2)}")
                    else:
                        print(f"[{partition}:{offset}] Received non-dict value: {val}")
                
                time.sleep(POLL_INTERVAL_SECONDS)
            else:
                time.sleep(IDLE_SLEEP_SECONDS)
        except ConsumerInstanceNotFound:
            continue
        except Exception as e:
            print(f"[Error] {e}")
            time.sleep(5)

if __name__ == "__main__":
    main()
