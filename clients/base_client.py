import base64
import json
import os
import subprocess
import urllib.request
import urllib.error
from urllib.parse import urlparse

class KafkaRestProxyClient:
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

    def _request(self, method, url, data=None, headers=None):
        body = json.dumps(data).encode("utf-8") if data else None
        req = urllib.request.Request(url, data=body, method=method)
        
        req.add_header("Authorization", self.auth_header)
        if headers:
            for k, v in headers.items():
                req.add_header(k, v)

        with urllib.request.urlopen(req, timeout=30) as response:
            if response.status == 204:
                return None
            return json.loads(response.read().decode("utf-8"))

    def get_schema_metadata(self, registry_uri, subject, version="latest"):
        # We need to build a request to the registry which might have different auth
        # But in our Aiven setup it's the same service user/pass
        # Remove embedded credentials from registry_uri for the URL
        parsed = urlparse(registry_uri)
        clean_registry_url = f"{parsed.scheme}://{parsed.hostname}:{parsed.port}"
        url = f"{clean_registry_url}/subjects/{subject}/versions/{version}"
        
        req = urllib.request.Request(url)
        req.add_header("Authorization", self.auth_header)
        with urllib.request.urlopen(req, timeout=10) as response:
            return json.loads(response.read().decode("utf-8"))

    @staticmethod
    def get_terraform_outputs():
        tf_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "terraform")
        result = subprocess.run(["tofu", "output", "-json"], capture_output=True, text=True, check=True, cwd=tf_dir)
        return json.loads(result.stdout)

    # --- Producer ---
    def publish(self, topic, payload, format="proto"):
        url = f"{self.base_url}/topics/{topic}"
        content_type = "application/vnd.kafka.protobuf.v2+json" if format == "proto" else "application/vnd.kafka.avro.v2+json"
        
        return self._request("POST", url, data=payload, headers={"Content-Type": content_type})

    # --- Consumer ---
    def create_consumer_instance(self, group_id, instance_id=None, format="proto", offset_reset="earliest"):
        url = f"{self.base_url}/consumers/{group_id}"
        # API expects 'protobuf', but we use 'proto' internally for coherency
        api_format = "protobuf" if format == "proto" else format
        data = {
            "format": api_format,
            "auto.offset.reset": offset_reset
        }
        if instance_id:
            data["name"] = instance_id
            
        return self._request("POST", url, data=data, headers={"Content-Type": "application/vnd.kafka.v2+json"})

    def subscribe(self, instance_base_url, topics):
        url = f"{instance_base_url}/subscription"
        data = {"topics": topics}
        return self._request("POST", url, data=data, headers={"Content-Type": "application/vnd.kafka.v2+json"})

    def poll(self, instance_base_url, format="proto"):
        url = f"{instance_base_url}/records"
        accept = "application/vnd.kafka.protobuf.v2+json" if format == "proto" else "application/vnd.kafka.avro.v2+json"
        return self._request("GET", url, headers={"Accept": accept})

    def delete_consumer_instance(self, instance_base_url):
        return self._request("DELETE", instance_base_url, headers={"Content-Type": "application/vnd.kafka.v2+json"})
