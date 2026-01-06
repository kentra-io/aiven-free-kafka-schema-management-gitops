import json
import os
from base_client import KafkaRestProxyClient

def main():
    outputs = KafkaRestProxyClient.get_terraform_outputs()
    client = KafkaRestProxyClient(
        rest_uri=outputs["kafka_rest_uri"]["value"],
        user=outputs["service_username"]["value"],
        password=outputs["service_password"]["value"]
    )

    # Note: product.py uses embedded schema in payload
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

    print(f"--- Publishing to product ---")
    resp = client.publish("product", payload, format="avro")
    print(f"Response: {json.dumps(resp)}")

if __name__ == "__main__":
    main()
