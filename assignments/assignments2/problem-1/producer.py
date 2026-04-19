"""
문제 1 - Kafka Producer (로컬 실행)
k3d 클러스터 내부 Kafka로 user-events 메시지를 발행합니다.

실행 전 확인:
  pip install kafka-python

실행:
  python3 producer.py
"""
import json
import time
import random
from datetime import datetime, timezone
from kafka import KafkaProducer

# k3d NodePort (외부 접근)
BOOTSTRAP_SERVERS = "localhost:30091"
TOPIC = "user-events"

EVENTS = ["login", "purchase", "view", "logout", "signup"]


producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    api_version=(3, 6, 0),
    acks=1,
    retries=0,
    request_timeout_ms=15000
)

print(f"Connected to Kafka: {BOOTSTRAP_SERVERS}")
print(f"Publishing to topic: {TOPIC}\n")
try:
  for i in range (100):
      msg = {
          "user_id": f"user_{random.randint(1, 500):04d}",
          "event": random.choice(EVENTS),
          "timestamp": datetime.now(timezone.utc).isoformat(),
      }

      future = producer.send(TOPIC, value=msg)
      print(f"[{i+1:03d}] Sent: {msg}")
      metadata = future.get(timeout=10)
      print("SUCCESS")
      print("topic:", metadata.topic)
      print("partition:", metadata.partition)
      print("offset:", metadata.offset)
      time.sleep(0.1)
except KeyboardInterrupt:
  print("Producer KeyInterrupt")
# except KafkaException as e:
#   print(f"kafka error : {e}")
except Exception as e:
  print(f"Error : {e}")
finally:
  producer.flush()
  producer.close()
  print(f"\nDone. 100 events → topic '{TOPIC}'")

# if __name__ == "__main__":
#     main() 