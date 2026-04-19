from kafka import KafkaProducer
import json
import time
import random
import logging
import argparse
from faker import Faker

# 로깅 설정
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092' # Docker 외부에서 접속 시
KAFKA_TOPIC = 'click_stream'
SUSPICIOUS_USER_ID = "suspicious_user_007" # 의심 활동 유도용 사용자 ID

fake = Faker()

def generate_click_event():
    """가상의 클릭 이벤트 데이터를 생성합니다. 특정 user_id를 지정할 수 있습니다."""
    event = {
        'user_id': fake.uuid4(), # 지정된 user_id 또는 랜덤 UUID
        'page_url': fake.uri(),
        'click_time': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        'referrer': fake.uri() if random.random() > 0.3 else None,
        'user_agent': fake.user_agent()
    }
    return event

#메인 실행 루프
def main():
    """메인 실행 함수. 지정된 시간 동안 또는 무한히 메시지를 생성하여 Kafka로 전송합니다.
       낮은 확률로 의심스러운 활동 패턴을 생성합니다.
    """
    producer = None
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        )
        logging.info(f"Kafka Producer initialized. Target topic: {KAFKA_TOPIC}")
    except Exception as e:
        logging.error(f"Failed to initialize Kafka Producer: {e}")
        return

    
    start_time = time.time()
    messages_sent_total = 0

    try:
        while True:
            messages_sent_this_second = 0
            second_start_time = time.time()
            num_messages_per_target_second = random.randint(10, 20)
            
            for _ in range(num_messages_per_target_second):
               
                click_event = generate_click_event()
                try:
                    producer.send(KAFKA_TOPIC, value=click_event)
                    messages_sent_this_second += 1
                    messages_sent_total += 1
                except Exception as e:
                    logging.error(f"Failed to send message: {e}")
                time.sleep(random.uniform(0.05, 0.1))

            logging.info(f"Producer: Sent {messages_sent_this_second} messages in the last second to click_stream.")

    except KeyboardInterrupt:
        logging.info("KeyboardInterrupt received. Shutting down producer...")
    except Exception as e:
        logging.error(f"An unexpected error occurred: {e}")
    finally:
        if producer:
            logging.info("Flushing and closing Kafka producer...")
            producer.flush()
            producer.close()
            logging.info("Producer closed.")
        logging.info(f"Total messages sent: {messages_sent_total}")

if __name__ == "__main__":
    main()