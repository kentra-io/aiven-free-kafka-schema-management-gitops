import json
import signal
import sys
import time
from base_client import KafkaRestProxyClient

# --- Configuration ---
POLL_INTERVAL_SECONDS = 0.5
IDLE_SLEEP_SECONDS = 1.0

def main():
    outputs = KafkaRestProxyClient.get_terraform_outputs()
    client = KafkaRestProxyClient(
        rest_uri=outputs["kafka_rest_uri"]["value"],
        user=outputs["service_username"]["value"],
        password=outputs["service_password"]["value"]
    )

    topic = "product-event-avro"
    group_id = "product-event-avro-group"
    instance_base_url = None

    def cleanup():
        if instance_base_url:
            print(f"\n[System] Closing consumer session...")
            try:
                client.delete_consumer_instance(instance_base_url)
                print("[System] Done.")
            except:
                pass

    def signal_handler(sig, frame):
        cleanup()
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)

    print(f"--- Starting Product Event Avro Consumer for '{topic}' ---")
    
    while True:
        try:
            if not instance_base_url:
                print(f"[System] Registering consumer in group '{group_id}'...")
                resp = client.create_consumer_instance(group_id, format="avro")
                instance_base_url = resp["base_uri"]
                
                print(f"[System] Subscribing to '{topic}'...")
                client.subscribe(instance_base_url, [topic])
                print("[System] Ready to poll.\n")

            records = client.poll(instance_base_url, format="avro")
            if records:
                for record in records:
                    val = record.get('value')
                    partition = record.get('partition')
                    offset = record.get('offset')
                    
                    print(f"\n[{partition}:{offset}] Raw Value: {json.dumps(val)}")
                    
                    if isinstance(val, dict):
                        # Avro union JSON mapping
                        if "ProductCreated" in val:
                            event_type = "ProductCreated"
                            event_data = val["ProductCreated"]
                        elif "ProductDeleted" in val:
                            event_type = "ProductDeleted"
                            event_data = val["ProductDeleted"]
                        else:
                            event_type = f"Unknown ({list(val.keys())})"
                            event_data = val
                        
                        print(f"[{partition}:{offset}] EVENT TYPE: {event_type}")
                        print(f"[{partition}:{offset}] DATA: {json.dumps(event_data, indent=2)}")
                
                time.sleep(POLL_INTERVAL_SECONDS)
            else:
                time.sleep(IDLE_SLEEP_SECONDS)

        except Exception as e:
            if "404" in str(e):
                print(f"[System] Consumer session expired. Resetting...")
                instance_base_url = None
            else:
                print(f"[Error] {e}")
                time.sleep(5)

if __name__ == "__main__":
    main()
