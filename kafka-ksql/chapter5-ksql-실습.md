# Kafka KSQL 실습

**Kafka 토픽 데이터를 KSQL로 처리하고 테이블로 저장**하는 실습 가이드입니다.

## 목차

1. [KSQL 개요](#1-ksql-개요)
2. [사전 준비](#2-사전-준비)
3. [Docker Compose 환경 구성](#3-docker-compose-환경-구성)
4. [KSQL CLI 접속 및 기본 명령어](#4-ksql-cli-접속-및-기본-명령어)
5. [스트림 생성 및 쿼리](#5-스트림-생성-및-쿼리)
6. [테이블 생성 및 쿼리](#6-테이블-생성-및-쿼리)
7. [타임 윈도우 집계](#7-타임-윈도우-집계)
8. [스트림 조인](#8-스트림-조인)
9. [REST API 활용](#9-rest-api-활용)
10. [정리 및 마무리](#10-정리-및-마무리)

## 1. KSQL 개요

### KSQL이란?

KSQL은 Kafka를 위한 SQL 기반 스트림 처리 엔진으로, 카프카 토픽 데이터를 실시간으로 분석하고 처리할 수 있는 도구입니다. 데이터 파이프라인 구축 방식은 크게 세 가지로 구분할 수 있습니다:

1. **Kafka Client를 이용한 Consumer/Producer 직접 구현 배포**
   - 가장 낮은 수준의 추상화
   - 프로그래밍 지식이 많이 필요함

2. **Kafka Streams API 라이브러리를 이용한 어플리케이션 구현 배포**
   - 중간 수준의 추상화
   - Java/Scala 프로그래밍 필요

3. **KSQL 문으로 로직 구현하고 KSQL 서버에 배포**
   - 가장 높은 수준의 추상화
   - SQL 지식만으로 스트림 처리 가능

### KSQL의 주요 특징

- **SQL 유사 문법**: 친숙한 SQL 문법으로 복잡한 스트림 처리 구현
- **서버 기반 아키텍처**: 별도 어플리케이션 배포 없이 KSQL 서버에서 쿼리 실행
- **다양한 접근 방식**: CLI, REST API 등을 통한 접근
- **스트림과 테이블 개념**: 이벤트 스트림과 상태 테이블 모델링 지원
- **실시간 처리**: 토픽 데이터에 대한 실시간 변환 및 분석 가능

### KSQL 구성

KSQL은 크게 두 가지 구성요소로 이루어져 있습니다:

1. **KSQL 서버(엔진)**: SQL 쿼리를 실행하고 처리하는 서버
2. **KSQL 클라이언트**: 서버에 쿼리를 전달하는 CLI 또는 REST API


## 2. 실습 개요: 스트림 및 테이블 관계도

```mermaid
graph TD
    %% 토픽 정의
    orders[("Kafka 토픽: orders")]
    customers[("Kafka 토픽: customers")]
    deliveries[("Kafka 토픽: deliveries")]
    orders_timestamped_topic[("Kafka 토픽: orders_timestamped")]

    %% 스트림 정의
    orders_stream["STREAM: orders_stream"]
    orders_timestamped["STREAM: orders_timestamped"]
    deliveries_stream["STREAM: deliveries_stream"]
    orders_enriched["STREAM: orders_enriched"]
    orders_with_delivery["STREAM: orders_with_delivery"]

    %% 테이블 정의
    customers_table["TABLE: customers_table"]
    menu_counts_5min["TABLE: menu_counts_5min"]

    %% 연결 관계 (토픽 -> 스트림/테이블)
    orders --> orders_stream
    customers --> customers_table
    deliveries --> deliveries_stream
    orders_timestamped_topic --> orders_timestamped

    %% 데이터 변환 및 처리 흐름
    orders_stream --> |"PARTITION BY order_id"| orders_timestamped
    orders_timestamped --> |"WINDOW TUMBLING (5 MIN)"| menu_counts_5min
    
    %% 조인 관계
    orders_stream --> orders_enriched
    customers_table --> |"LEFT JOIN"| orders_enriched
    
    orders_stream --> orders_with_delivery
    deliveries_stream --> |"INNER JOIN WITHIN 1 HOUR"| orders_with_delivery

    %% 스타일 정의
    classDef kafkaTopic fill:#f9d6c1,stroke:#d88c51,stroke-width:2px
    classDef stream fill:#c6e5ff,stroke:#3973ac,stroke-width:2px
    classDef table fill:#c3e6c3,stroke:#5d9454,stroke-width:2px
    
    %% 스타일 적용
    class orders,customers,deliveries,orders_timestamped_topic kafkaTopic
    class orders_stream,orders_timestamped,deliveries_stream,orders_enriched,orders_with_delivery stream
    class customers_table,menu_counts_5min table
```

위 다이어그램은 실습에서 다루는 모든 토픽, 스트림, 테이블 간의 관계를 보여줍니다:

- **주황색 노드**: Kafka 토픽
- **파란색 노드**: KSQL 스트림
- **초록색 노드**: KSQL 테이블

실습에서는 다음과 같은 데이터 흐름을 구현합니다:
1. `orders` 토픽의 주문 데이터를 `orders_stream` 스트림으로 처리
2. `customers` 토픽의 고객 데이터를 `customers_table` 테이블로 관리
3. `deliveries` 토픽의 배송 데이터를 `deliveries_stream` 스트림으로 처리
4. 주문-고객 조인(`orders_enriched`), 주문-배송 조인(`orders_with_delivery`), 시간 윈도우 집계(`menu_counts_5min`) 등 구현

## 3. 사전 준비

### 필요한 소프트웨어
- Docker 및 Docker Compose
- 터미널 또는 명령 프롬프트
- 텍스트 에디터 (VS Code 등)
- 웹 브라우저 (Confluent Control Center 접속용)

Docker와 Docker Compose가 설치되어 있는지 확인하세요.
```bash
# Docker 버전 확인
docker --version

# Docker Compose 버전 확인
docker-compose --version

# Docker 서비스 실행 상태 확인
docker info
```

## 4. Docker Compose 환경 구성

### Docker Compose 환경 준비

이 실습에서는 Confluent Platform의 cp-all-in-one 환경을 사용합니다.

```bash
# 작업 디렉토리 생성 및 이동
mkdir -p ~/kafka-docker-envs
cd kafka-docker-envs/cp-all-in-one/cp-all-in-one-kraft


# 아직 클론을 하지 않았다면 Confluent 클론해서 사용
git clone https://github.com/confluentinc/cp-all-in-one.git
cd cp-all-in-one/cp-all-in-one-kraft
```

### Docker Compose 환경 시작

모든 서비스를 시작합니다:

```bash
# Docker Compose 실행 (백그라운드 모드)
docker-compose up -d

# 컨테이너 실행 상태 확인
docker-compose ps

# 모든 서비스가 정상적으로 실행되었는지 확인
docker ps | grep ksqldb
```

Confluent Docker 이미지에는 다음 구성 요소가 포함되어 있습니다:
- Kafka 브로커
- Schema Registry
- Kafka Connect
- KSQL 서버
- Confluent Control Center

## 5. KSQL CLI 접속 및 기본 명령어

### KSQL CLI 접속

KSQL CLI를 통해 KSQL 서버에 접속합니다:

```bash
# KSQL 컨테이너에 접속하여 CLI 실행
docker exec -it ksqldb-cli ksql http://ksqldb-server:8088
```

### 기본 명령어

KSQL CLI에서 사용할 수 있는 기본 명령어입니다:

```sql
-- 도움말 보기
HELP;

-- 모든 토픽 목록 보기
SHOW TOPICS;

-- 모든 스트림 목록 보기
SHOW STREAMS;

-- 모든 테이블 목록 보기
SHOW TABLES;

-- 스트림/테이블 상세 정보 보기
DESCRIBE <stream_name>;
DESCRIBE <stream_name> EXTENDED;

-- 쿼리 목록 보기
SHOW QUERIES;

-- 쿼리 종료
TERMINATE <query_id>;
```

### 주요 KSQL 개념 이해하기

#### EMIT CHANGES의 의미와 필요성

KSQL에서 쿼리를 실행할 때 `EMIT CHANGES`를 사용하는 이유는 다음과 같습니다:

- **스트림 처리의 특성**: KSQL은 스트림 처리 엔진으로, 데이터는 끊임없이 흐르는 이벤트 스트림입니다. `EMIT CHANGES`는 이러한 스트림 특성을 반영하여 결과가 지속적으로 변경될 수 있음을 나타냅니다.

- **쿼리 타입 구분**:
  - **푸시 쿼리(Push Query)**: `EMIT CHANGES`를 포함하며, 시간이 지남에 따라 지속적으로 업데이트되는 결과를 반환
  - **풀 쿼리(Pull Query)**: 특정 시점의 현재 상태만 반환하며, 주로 테이블에 사용

구분 | Push Query | Pull Query
---- | ---- | ----
동작 방식 | 데이터 변경이 생기면 계속 스트리밍해서 결과를 "푸시(push)" 해줌 | 지정한 시점에 저장된 값을 "당겨(pull)" 옴
트리거 | 이벤트 발생할 때마다 | 요청할 때마다
대표 명령어 | SELECT ... EMIT CHANGES; | SELECT ...; (without EMIT CHANGES)
대상 | Stream, Table | Materialized Table (queryable table)
특징 | 결과가 계속 흐른다 (끝나지 않음) | 한 번 쿼리하고 응답 받고 끝남
예시 | 실시간 주문 흐름 모니터링 | 고객 ID로 특정 고객 정보 조회

- **주의사항**: 모든 `EMIT CHANGES` 쿼리는 `CTRL+C`로 중지할 때까지 실행됩니다. 결과를 제한하려면 `LIMIT` 절을 함께 사용할 수 있습니다.

#### AUTO.OFFSET.RESET 설정의 의미

`auto.offset.reset` 설정은 Kafka 소비자가 토픽의 어느 위치부터 메시지를 읽기 시작할지 결정하는 중요한 설정입니다.

- **주요 옵션**:
  - **`earliest`**: 토픽의 가장 처음부터 모든 메시지를 읽음
  - **`latest`**(기본값): 현재 시점부터 새로 들어오는 메시지만 읽음

- **설정 방법**:
```sql
SET 'auto.offset.reset' = 'earliest';
```

- **주의사항**: 기본값은 `latest`이므로, 이미 토픽에 있는 데이터를 보려면 반드시 `auto.offset.reset`을 `earliest`로 설정해야 합니다.

## 6. 스트림 생성 및 쿼리

### 테스트 데이터 생성

샘플 데이터를 생성할 토픽을 만들고, 데이터를 생성합니다:

```bash
# orders 토픽 생성
docker exec broker kafka-topics --bootstrap-server broker:29092 --create --topic orders --partitions 4 --replication-factor 1

# 샘플 데이터 생성
cat > orders-data.json << 'EOF'
{"order_id": 1, "menu": "Hamburger", "price": 5000, "quantity": 2, "customer_id": 101, "order_time": "2025-01-01T12:30:00"}
{"order_id": 2, "menu": "Cheeseburger", "price": 6000, "quantity": 1, "customer_id": 102, "order_time": "2025-01-01T12:33:00"}
{"order_id": 3, "menu": "Chicken Sandwich", "price": 7000, "quantity": 3, "customer_id": 103, "order_time": "2025-01-01T12:35:00"}
{"order_id": 4, "menu": "Hamburger", "price": 5000, "quantity": 1, "customer_id": 101, "order_time": "2025-01-01T12:37:00"}
{"order_id": 5, "menu": "Bulgogi Burger", "price": 8000, "quantity": 2, "customer_id": 104, "order_time": "2025-01-01T12:40:00"}
EOF

```

### 스트림 생성

KSQL CLI에서 토픽 데이터에 기반한 스트림을 생성합니다:

```sql
-- 스트림 생성
CREATE STREAM orders_stream (
    order_id VARCHAR,
    menu VARCHAR,
    price INTEGER,
    quantity INTEGER,
    customer_id VARCHAR,
    order_time VARCHAR
) WITH (
    KAFKA_TOPIC='orders',
    VALUE_FORMAT='JSON'
);

-- 생성된 스트림 확인
SHOW STREAMS;

-- 스트림 데이터 확인
SELECT * FROM orders_stream EMIT CHANGES LIMIT 5;
```
새로운 터미널을 열어서 데이터를 주입합니다.:
```bash
cat orders-data.json | docker exec -i broker kafka-console-producer --bootstrap-server broker:29092 --topic orders
```

### 스트림 쿼리

KSQL을 사용해 스트림 데이터를 쿼리하고 데이터를 주입한 뒤 결과를 확인해봅니다.:

```sql
-- 특정 메뉴의 주문만 필터링
SELECT order_id, menu, price, quantity, customer_id
FROM orders_stream
WHERE menu = 'Hamburger'
EMIT CHANGES;

-- 주문 총액 계산
SELECT order_id, menu, price * quantity AS total_price
FROM orders_stream
EMIT CHANGES;

-- 고객별 주문 조회
SELECT customer_id, menu, price * quantity AS total_price
FROM orders_stream
WHERE customer_id = 101
EMIT CHANGES;
```
토픽의 처음부터 데이터를 확인할 수 있도록 설정합니다.
```sql
SET 'auto.offset.reset' = 'earliest';
```
> **참고**: `auto.offset.reset`을 'earliest'로 설정하면 토픽에 있는 모든 과거 데이터부터 조회합니다. 기본값은 'latest'로, 쿼리 실행 이후에 들어오는 새 데이터만 처리합니다.

다시 한 번 쿼리를 실행해 봅니다.
```sql
SELECT order_id, menu, price, quantity, customer_id
FROM orders_stream
WHERE menu = 'Hamburger'
EMIT CHANGES;
```

## 7. 테이블 생성 및 쿼리

### 테스트 데이터 생성

고객 정보를 위한 토픽을 생성하고 데이터를 주입합니다:

```bash
# customers 토픽 생성
docker exec broker kafka-topics --bootstrap-server broker:29092 --create --topic customers --partitions 4 --replication-factor 1

# 키 값을 포함한 샘플 데이터 생성 (테이블에서 사용하기에 적합)
cat > customers-data-key.txt << 'EOF'
101:{"customer_id": 101, "name": "김철수", "email": "kim@example.com", "level": "Gold"}
102:{"customer_id": 102, "name": "이영희", "email": "lee@example.com", "level": "Silver"}
103:{"customer_id": 103, "name": "박민수", "email": "park@example.com", "level": "Bronze"}
104:{"customer_id": 104, "name": "정지연", "email": "jung@example.com", "level": "Gold"}
EOF

# 데이터 주입 (키를 포함한 데이터 - 테이블에 적합)
cat customers-data-key.txt | docker exec -i broker kafka-console-producer --bootstrap-server broker:29092 --topic customers --property "parse.key=true" --property "key.separator=:"
```

### 테이블 생성

KSQL CLI에서 고객 정보를 담을 테이블을 생성합니다:

```sql
-- 테이블 생성 (키가 있는 상태 저장소)
CREATE TABLE customers_table (
    customer_id VARCHAR PRIMARY KEY,
    name VARCHAR,
    email VARCHAR,
    level VARCHAR
) WITH (
    KAFKA_TOPIC='customers',
    VALUE_FORMAT='JSON',
    KEY_FORMAT='KAFKA'  -- 키 형식을 명시적으로 지정
);

-- 생성된 테이블 확인
SHOW TABLES;

-- 테이블 스키마 확인
DESCRIBE customers_table;

-- 테이블 데이터 확인 (중요: auto.offset.reset 설정 필요)
SET 'auto.offset.reset' = 'earliest';
SELECT * FROM customers_table EMIT CHANGES;
```

> **주의사항**: 테이블은 키-값 저장소이므로 메시지에 키가 있어야 합니다. 키가 없는 메시지는 테이블에서 제대로 조회되지 않을 수 있습니다. 키가 없는 메시지가 있는 경우:
> 1. `PRINT 'customers' FROM BEGINNING;` 명령으로 키 상태 확인
> 2. 키가 없다면(`key: <null>`) 키를 포함하여 데이터를 다시 주입

### 테이블 쿼리

테이블 데이터를 쿼리합니다:

```sql
-- 특정 고객 조회
SET 'auto.offset.reset' = 'earliest';
SELECT customer_id, name, level
FROM customers_table
WHERE customer_id = '101'
EMIT CHANGES;

-- 등급별 고객 수 카운트
SELECT level, COUNT(*) AS customer_count
FROM customers_table
GROUP BY level
EMIT CHANGES;
```

> **중요**: 테이블을 쿼리할 때는 `EMIT CHANGES`가 필수적입니다. 테이블 쿼리에 `EMIT CHANGES`를 사용하지 않으면 "테이블이 쿼리 가능하지 않다"는 오류가 발생할 수 있습니다. 테이블은 시간에 따라 변화하는 최신 상태를 유지하며, `EMIT CHANGES`를 통해 테이블 업데이트를 실시간으로 모니터링할 수 있습니다.

## 8. 타임 윈도우 집계

### 시간 기반 스트림 생성

타임스탬프가 포함된 스트림을 생성합니다:

```sql
-- 타임스탬프가 포함된 스트림 생성
CREATE STREAM orders_timestamped WITH (
    KAFKA_TOPIC='orders_timestamped',
    VALUE_FORMAT='JSON',
    TIMESTAMP='order_time',  -- 타임스탬프 컬럼 지정
    TIMESTAMP_FORMAT='yyyy-MM-dd''T''HH:mm:ss'
) AS
SELECT * FROM orders_stream
PARTITION BY order_id;
```


```bash
cat > more-orders-data.json << 'EOF'
{"order_id": 6, "menu": "Americano", "price": 4500, "quantity": 2, "customer_id": 105, "order_time": "2025-01-01T08:02:00"}
{"order_id": 7, "menu": "Latte", "price": 5500, "quantity": 1, "customer_id": 106, "order_time": "2025-01-01T08:05:00"}
{"order_id": 8, "menu": "Croissant", "price": 3500, "quantity": 3, "customer_id": 105, "order_time": "2025-01-01T08:05:30"}
{"order_id": 9, "menu": "Americano", "price": 4500, "quantity": 1, "customer_id": 107, "order_time": "2025-01-01T08:07:00"}
{"order_id": 10, "menu": "Sandwich", "price": 6500, "quantity": 1, "customer_id": 108, "order_time": "2025-01-01T08:10:00"}
{"order_id": 11, "menu": "Latte", "price": 5500, "quantity": 2, "customer_id": 109, "order_time": "2025-01-01T08:12:00"}
{"order_id": 12, "menu": "Americano", "price": 4500, "quantity": 1, "customer_id": 110, "order_time": "2025-01-01T08:14:00"}
{"order_id": 13, "menu": "Bagel", "price": 4000, "quantity": 2, "customer_id": 111, "order_time": "2025-01-01T08:15:00"}
{"order_id": 14, "menu": "Hamburger", "price": 5000, "quantity": 1, "customer_id": 112, "order_time": "2025-01-01T11:30:00"}
{"order_id": 15, "menu": "Cheeseburger", "price": 6000, "quantity": 2, "customer_id": 113, "order_time": "2025-01-01T11:32:00"}
{"order_id": 16, "menu": "French Fries", "price": 3000, "quantity": 3, "customer_id": 114, "order_time": "2025-01-01T11:35:00"}
{"order_id": 17, "menu": "Hamburger", "price": 5000, "quantity": 2, "customer_id": 115, "order_time": "2025-01-01T11:37:00"}
{"order_id": 18, "menu": "Coke", "price": 2000, "quantity": 4, "customer_id": 113, "order_time": "2025-01-01T11:38:00"}
{"order_id": 19, "menu": "Chicken Sandwich", "price": 7000, "quantity": 2, "customer_id": 116, "order_time": "2025-01-01T11:40:00"}
{"order_id": 20, "menu": "Hamburger", "price": 5000, "quantity": 1, "customer_id": 117, "order_time": "2025-01-01T11:41:00"}
{"order_id": 21, "menu": "Cheeseburger", "price": 6000, "quantity": 1, "customer_id": 118, "order_time": "2025-01-01T11:44:00"}
{"order_id": 22, "menu": "Chicken Sandwich", "price": 7000, "quantity": 1, "customer_id": 119, "order_time": "2025-01-01T11:45:00"}
{"order_id": 23, "menu": "Steak", "price": 15000, "quantity": 2, "customer_id": 120, "order_time": "2025-01-01T18:02:00"}
{"order_id": 24, "menu": "Pasta", "price": 12000, "quantity": 1, "customer_id": 121, "order_time": "2025-01-01T18:05:00"}
{"order_id": 25, "menu": "Wine", "price": 9000, "quantity": 2, "customer_id": 120, "order_time": "2025-01-01T18:07:00"}
{"order_id": 26, "menu": "Steak", "price": 15000, "quantity": 1, "customer_id": 122, "order_time": "2025-01-01T18:12:00"}
{"order_id": 27, "menu": "Salad", "price": 8000, "quantity": 1, "customer_id": 123, "order_time": "2025-01-01T18:15:00"}
{"order_id": 28, "menu": "Pasta", "price": 12000, "quantity": 2, "customer_id": 124, "order_time": "2025-01-01T18:18:00"}
{"order_id": 29, "menu": "Cheesecake", "price": 7000, "quantity": 3, "customer_id": 125, "order_time": "2025-01-01T18:22:00"}
{"order_id": 30, "menu": "Ice Cream", "price": 5000, "quantity": 2, "customer_id": 126, "order_time": "2025-01-01T18:25:00"}
EOF

cat more-orders-data.json | docker exec -i broker kafka-console-producer --bootstrap-server broker:29092 --topic orders
```

### 시간 윈도우 집계

시간 윈도우를 기준으로 데이터를 집계합니다:

```sql
-- 5분 간격으로 메뉴별 주문량 집계
CREATE TABLE menu_counts_5min AS
SELECT
    menu,
    COUNT(*) AS order_count,
    SUM(quantity) AS total_quantity,
    SUM(price * quantity) AS total_sales
FROM orders_timestamped
WINDOW TUMBLING (SIZE 5 MINUTES)
GROUP BY menu
EMIT CHANGES;

-- 집계 결과 확인
SELECT * FROM menu_counts_5min EMIT CHANGES;

```

## 9. 스트림 조인

### 스트림과 테이블 조인

주문 스트림과 고객 테이블을 조인합니다:

```sql
-- 주문 스트림과 고객 테이블 조인
CREATE STREAM orders_enriched AS
SELECT
    o.order_id,
    o.menu,
    o.price,
    o.quantity,
    o.customer_id,
    c.name AS customer_name,
    c.level AS customer_level
FROM orders_stream o
LEFT JOIN customers_table c ON o.customer_id = c.customer_id;

-- 조인 결과 확인
SELECT * FROM orders_enriched EMIT CHANGES LIMIT 5;
```

### 스트림 간 조인

두 스트림 간의 조인도 가능합니다. 배송 정보가 담긴 스트림을 생성해 봅시다:

```bash
# delivery 토픽 생성
docker exec broker kafka-topics --bootstrap-server broker:29092 --create --topic deliveries --partitions 4 --replication-factor 1

# 샘플 데이터 생성
cat > deliveries-data.json << 'EOF'
{"delivery_id": 1001, "order_id": 1, "status": "DELIVERED", "delivery_time": "2023-01-01T13:00:00"}
{"delivery_id": 1002, "order_id": 2, "status": "IN_TRANSIT", "delivery_time": "2023-01-01T13:10:00"}
{"delivery_id": 1003, "order_id": 3, "status": "PREPARING", "delivery_time": "2023-01-01T13:05:00"}
EOF

# 데이터 주입
cat deliveries-data.json | docker exec -i broker kafka-console-producer --bootstrap-server broker:29092 --topic deliveries
```

KSQL에서 배송 스트림을 생성하고 주문 스트림과 조인합니다:

```sql
-- 배송 스트림 생성
CREATE STREAM deliveries_stream (
    delivery_id VARCHAR,
    order_id VARCHAR,
    status VARCHAR,
    delivery_time VARCHAR
) WITH (
    KAFKA_TOPIC='deliveries',
    VALUE_FORMAT='JSON'
);

-- 스트림 간 조인 (1시간 이내 매치되는 레코드 조인)
CREATE STREAM orders_with_delivery AS
SELECT
    o.order_id,
    o.menu,
    o.customer_id,
    d.delivery_id,
    d.status AS delivery_status,
    d.delivery_time
FROM orders_stream o
INNER JOIN deliveries_stream d WITHIN 1 HOURS ON o.order_id = d.order_id;

-- 조인 결과 확인
SELECT * FROM orders_with_delivery EMIT CHANGES;
```

## 10. REST API 활용

KSQL은 REST API를 통해서도 접근 가능합니다.

### 서버 정보 조회

```bash
# 서버 정보 조회
curl -X GET http://localhost:8088/info

# 스트림 목록 조회
curl -X POST \
  http://localhost:8088/ksql \
  -H 'Content-Type: application/vnd.ksql.v1+json' \
  -d '{"ksql": "SHOW STREAMS;", "streamsProperties": {}}'
```

### 쿼리 실행

```bash
# 쿼리 실행
curl -X POST \
  http://localhost:8088/query \
  -H 'Content-Type: application/vnd.ksql.v1+json' \
  -d '{
  "ksql": "SELECT * FROM orders_stream WHERE menu = '\''Hamburger'\'' EMIT CHANGES LIMIT 2;",
  "streamsProperties": {}
}'

# 새 터미널을 열어 데이터 주입
cat orders-data.json | docker exec -i broker kafka-console-producer --bootstrap-server broker:29092 --topic orders
```



## 11. 정리 및 마무리

### 생성된 객체 삭제

```sql
-- 객체 삭제 시 생성 역 순으로 삭제 추천 (dependency 때문에 순서가 중요함)

-- 테이블과 스트림 삭제
DROP STREAM IF EXISTS orders_enriched DELETE TOPIC;

DROP TABLE IF EXISTS customers_table DELETE TOPIC;
DROP TABLE IF EXISTS menu_counts_5min DELETE TOPIC;

DROP STREAM IF EXISTS orders_timestamped DELETE TOPIC;
DROP STREAM IF EXISTS orders_with_delivery DELETE TOPIC;
DROP STREAM IF EXISTS orders_stream DELETE TOPIC;
DROP STREAM IF EXISTS deliveries_stream DELETE TOPIC;
```

### Docker Compose 환경 정지

```bash
# Docker Compose 환경 정지 및 컨테이너 제거
docker-compose down

# 볼륨까지 모두 제거하려면
docker-compose down -v
```

## 학습 요약

이 실습을 통해 다음 내용을 학습했습니다:

1. **KSQL의 기본 개념과 아키텍처**
   - 스트림과 테이블의 차이점과 활용법
   - KSQL 서버와 클라이언트 구성

2. **KSQL을 사용한 데이터 스트림 처리**
   - 스트림 및 테이블 생성 및 쿼리
   - 필터링, 변환, 집계 등 데이터 처리
   - 시간 윈도우를 이용한 집계 분석

3. **고급 KSQL 기능**
   - 스트림과 테이블 조인
   - 스트림 간 조인
   - REST API 활용 방법

## 심화 학습 방향

- 복잡한 조인 및 변환 시나리오 구현
- UDF(User-Defined Functions) 개발 및 적용
- 멀티 클러스터 환경에서의 KSQL 배포 전략
- Kafka Connect와 KSQL을 결합한 엔드-투-엔드 파이프라인 구축

## 참고 자료

- [Confluent KSQL 공식 문서](https://docs.confluent.io/platform/current/ksqldb/index.html)
- [KSQL 쿼리 문법 가이드](https://docs.confluent.io/platform/current/ksqldb/reference/index.html)
- [Kafka Streams vs KSQL](https://docs.confluent.io/platform/current/streams/developer-guide/compare-streams-ksqldb.html)
- [KSQL GitHub 저장소](https://github.com/confluentinc/ksql) 