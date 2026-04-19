# Kafka-Airflow 연동 실습 가이드라인

## 개요

이 가이드는 Apache Kafka와 Apache Airflow를 연동하여 이벤트 기반 워크플로우를 구현하는 과정을 안내합니다. 실습을 통해 Kafka 메시지를 기반으로 Airflow DAG를 트리거하고 자동화된 데이터 파이프라인을 구성하는 방법을 배울 수 있습니다.

### 실습 시나리오: 반려동물 산책 알림 시스템
- Kafka에 반려동물 상태 메시지를 전송합니다
- Airflow가 Kafka를 실시간으로 모니터링합니다
- 반려동물이 'zoomy' 또는 'bouncy' 상태일 때 산책 워크플로우가 자동으로 트리거됩니다

### 사전 준비사항
- Docker 및 Docker Compose가 설치되어 있어야 합니다
- 8080(Airflow), 9092(Kafka) 포트가 사용 가능해야 합니다
- 약 2~4GB의 여유 메모리가 필요합니다

## 1단계: 환경 설정

### Docker 환경 실행
```bash
# 프로젝트 디렉토리로 이동
cd kafka-spark-airflow

# Docker Compose를 사용하여 서비스 시작
docker-compose up -d
```

### 서비스 상태 확인
```bash
# 컨테이너 상태 확인
docker ps

# 필요시 로그 확인
docker logs airflow
docker logs kafka
```

> 💡 **체크포인트**: 모든 컨테이너가 실행 중이며 `Status` 열에 "Up"으로 표시되어야 합니다.

### Airflow UI 접속
- 브라우저에서 http://localhost:8080 접속
- 로그인 정보:
  - 사용자명: `airflow`
  - 비밀번호: `airflow`

> 💡 **체크포인트**: Airflow UI가 정상적으로 로드되고 로그인이 가능해야 합니다.

## 2단계: Kafka 연결 설정

### kafka_default 연결 설정
```bash
docker exec -it airflow airflow connections add kafka_default `
    --conn-type 'kafka' `
    --conn-host 'kafka' `
    --conn-port '29092' `
    --conn-extra '{"bootstrap.servers":"kafka:29092", "group.id":"airflow_group", "security.protocol":"PLAINTEXT"}'
```

### kafka_listener 연결 설정
```bash
docker exec -it airflow airflow connections add kafka_listener `
    --conn-type 'kafka' `
    --conn-host 'kafka' `
    --conn-port '29092' `
    --conn-extra '{"bootstrap.servers":"kafka:29092", "group.id":"airflow_listeners", "security.protocol":"PLAINTEXT", "auto.offset.reset":"earliest"}'
```

> 💡 **체크포인트**: Connections 목록에 `kafka_default`와 `kafka_listener` 항목이 표시되어야 합니다.

설정이 성공적으로 추가되었는지 확인하려면 다음 명령어를 사용할 수 있습니다:
```bash
docker exec -it airflow airflow connections get kafka_default
docker exec -it airflow airflow connections get kafka_listener
```

## 3단계: Kafka 토픽 설정

### 토픽 생성
1. 터미널에서 다음 명령 실행:
```bash
docker exec -it kafka /usr/bin/kafka-topics --create --topic my_topic --bootstrap-server kafka:29092 --partitions 1 --replication-factor 1
```

### 토픽 확인
```bash
docker exec -it kafka /usr/bin/kafka-topics --list --bootstrap-server kafka:29092
```

> 💡 **체크포인트**: 명령 실행 후 `my_topic`이 목록에 표시되어야 합니다.

## 4단계: 워크플로우 활성화

### DAG 활성화
1. Airflow UI에서 다음 DAG 활성화(토글 버튼 클릭):
   - `listen_to_the_stream` 
   - `produce_consume_treats`
   - `walking_my_pet`

> 💡 **체크포인트**: 각 DAG 옆의 토글 버튼이 파란색(활성화 상태)으로 변경되어야 합니다.

## 5단계: 워크플로우 이해하기


### 5.1 주요 DAG 파일 소개

이 실습에서 사용할 세 가지 주요 DAG 파일에 대해 알아봅시다:

#### 5.1.1 produce_consume_treats.py

이 DAG는 Kafka 토픽에 메시지를 생성하고 소비하는 기본 예제입니다.
- **주요 컴포넌트**:
  - `ProduceToTopicOperator`: Kafka 토픽에 메시지 생성
  - `ConsumeFromTopicOperator`: Kafka 토픽에서 메시지 소비
  - `prod_function`: 반려동물 상태 메시지 생성 로직
  - `consume_function`: 소비된 메시지 처리 로직

- **실행 방법**: 
  - 수동으로 트리거되도록 설계됨 (schedule=None)
  - Airflow UI에서 수동으로 실행


```python
# 메시지 생성 함수
def prod_function(num_treats, pet_name):
    """특정 수(`num_treats`)의 메시지를 생성합니다. 각 메시지는 반려동물 이름, 간식 후 기분,
    시리즈의 마지막 간식인지 여부를 포함합니다."""
    for i in range(num_treats):
        final_treat = False
        pet_mood_post_treat = random.choices(
            ["satisfied", "happy", "zoomy", "bouncy"], weights=[2, 2, 1, 1], k=1
        )[0]
        if i + 1 == num_treats:
            final_treat = True
        yield (
            json.dumps(i),
            json.dumps(
                {
                    "pet_name": pet_name,
                    "pet_mood_post_treat": pet_mood_post_treat,
                    "final_treat": final_treat,
                }
            ),
        )
```

이 함수는 Kafka 메시지를 생성합니다. 각 메시지는 다음 정보를 포함합니다:
- 반려동물 이름
- 간식 후 기분 상태 (가중치 적용된 랜덤 선택)
- 마지막 간식 여부


#### 5.1.2 listen_to_the_stream.py

이 DAG는 Kafka 토픽을 지속적으로 모니터링하고 특정 조건에 따라 다운스트림 DAG를 트리거합니다.
- 연속적으로 실행됨 (schedule="@continuous")
- `AwaitMessageTriggerFunctionSensor`를 사용하여 Kafka 토픽 모니터링
- 반려동물이 "zoomy" 또는 "bouncy" 상태이고 마지막 간식일 때 다운스트림 DAG 트리거

```python
def listen_function(message, pet_moods_needing_a_walk=[]):
    """메시지를 확인하여 반려동물이 간식 시리즈의 마지막에 
    `pet_moods_needing_a_walk` 목록에 있는 기분 상태인지 확인합니다."""
    message_content = json.loads(message.value())
    print(f"전체 메시지: {message_content}")
    pet_name = message_content["pet_name"]
    pet_mood_post_treat = message_content["pet_mood_post_treat"]
    final_treat = message_content["final_treat"]
    if final_treat:
        if pet_mood_post_treat in pet_moods_needing_a_walk:
            return pet_name, pet_mood_post_treat
```

이 함수는 Kafka 메시지를 확인하고 다음 조건을 모두 충족할 때만 값을 반환합니다:
1. 마지막 간식인 경우 (`final_treat` = True)
2. 반려동물 기분이 "zoomy" 또는 "bouncy"인 경우


#### 5.1.3 walking_my_pet.py

이 DAG는 `listen_to_the_stream` DAG에 의해 트리거되는 다운스트림 DAG입니다.
- 직접 스케줄링되지 않음 (schedule=None)
- 파라미터를 통해 반려동물 이름을 전달받음
- 간단한 작업(반려동물 산책 시뮬레이션) 수행


### 5.2 워크플로우 실행 순서 정리

1. `listen_to_the_stream` DAG가 자동으로 시작되어 Kafka 토픽 모니터링 시작
2. `produce_consume_treats` DAG를 수동으로 실행하여 메시지 생성
3. 특정 조건의 메시지가 감지되면 `listen_to_the_stream`의 센서가 활성화
4. 센서 활성화 시 `walking_my_pet` DAG가 자동으로 트리거됨
5. `walking_my_pet` DAG가 완료된 후 `listen_to_the_stream`이 계속 모니터링

## 6단계: 워크플로우 테스트

### 워크플로우 동작 확인
1. `produce_consume_treats`의 조건문을 True로 처리 후 DAG 실행
2. DAGs 탭에서:
    - `produce_consume_treats` 실행 후, 
    - `listen_to_the_stream`의 상태가 Deferred에서 Running으로 변경되는지 확인
    - `walking_my_pet`가 Trigger되어 실행되는지 확인
3. `produce_consume_treats`를 원복한 후 `docker restart airflow` 실행

### 워크플로우 실행
1. `listen_to_the_stream` DAG가 자동으로 시작되고 "Deferred" 상태로 전환되는지 확인:
   - "Deferred" 상태는 Airflow 2.8.1의 비동기 태스크 처리 기능을 나타냅니다
   - 이 상태는 Kafka 센서가 메시지를 기다리는 동안 워커 슬롯을 차지하지 않고 효율적으로 대기하고 있음을 의미합니다
   - 이는 [Airflow의 Deferrable Operators](https://airflow.apache.org/docs/apache-airflow/stable/concepts/deferring.html) 기능으로, 확장성과 자원 활용도를 높여줍니다

2. `produce_consume_treats` DAG 수동 실행:
   - DAG 행에서 "▶ Trigger DAG" 버튼 클릭
   - 설정 창에서 `treat_count`를 5로, `pet_name`을 "멍멍이"로 설정 (또는 원하는 값)
   - "Trigger" 버튼 클릭

### 실행 결과 확인
1. `produce_consume_treats` DAG의 로그 확인:
   - DAG 실행 목록에서 가장 최근 실행 클릭
   - `produce_treats` 태스크 클릭 → "Log" 탭 확인
   - `consume_treats` 태스크 클릭 → "Log" 탭 확인
   ```
   [2025-04-22, 12:53:54 UTC] {logging_mixin.py:188} INFO - 메시지 #0: 안녕하세요 알렌님, 반려동물 뭉이이(가) 간식을 먹고 지금 Happy 상태입니다!
    [2025-04-22, 12:53:54 UTC] {logging_mixin.py:188} INFO - 메시지 #1: 안녕하세요 알렌님, 반려동물 뭉이이(가) 간식을 먹고 지금 Happy 상태입니다!
    [2025-04-22, 12:53:54 UTC] {logging_mixin.py:188} INFO - 메시지 #2: 안녕하세요 알렌님, 반려동물 뭉이이(가) 간식을 먹고 지금 zoomy 상태입니다!
    [2025-04-22, 12:53:54 UTC] {logging_mixin.py:188} INFO - 메시지 #3: 안녕하세요 알렌님, 반려동물 뭉이이(가) 간식을 먹고 지금 bouncy 상태입니다!
    [2025-04-22, 12:53:54 UTC] {logging_mixin.py:188} INFO - 메시지 #4: 안녕하세요 알렌님, 반려동물 뭉이이(가) 간식을 먹고 지금 bouncy 상태입니다!
   ```

2. `listen_to_the_stream` DAG 상태 확인:
   - DAG가 여전히 실행 중인지 확인
   - `listen_for_mood` 태스크 로그 확인
    ```
    *** Found logs served from host http://6ee8b278dd8c:8794/log/dag_id=listen_to_the_stream/run_id=scheduled__2023-04-01T00:00:00+00:00/task_id=listen_for_mood/attempt=1.log.trigger.89.log
    [2025-04-22, 14:46:21 UTC] {base.py:83} INFO - Using connection ID 'kafka_listener' for task execution.
    [2025-04-22, 14:46:36 UTC] {base.py:83} INFO - Using connection ID 'kafka_listener' for task execution.
    [2025-04-22, 14:51:03 UTC] {triggerer_job_runner.py:602} INFO - Trigger listen_to_the_stream/scheduled__2023-04-01T00:00:00+00:00/listen_for_mood/-1/1 (ID 12) fired: TriggerEvent<('뭉이', 'zoomy')>
    
    ...
    
    [2025-04-22, 15:00:45 UTC] {logging_mixin.py:188} INFO - Due to 뭉이 being in a zoomy mood, a walk is being initiated...
    [2025-04-22, 15:00:45 UTC] {trigger_dagrun.py:210} INFO - Waiting for walking_my_pet on 2025-04-22 15:00:45.882478+00:00 to become allowed state ['success'] ...
    ```

3. 조건 충족 시 `walking_my_pet` DAG 확인:
   - DAG 목록에서 최근 트리거된 실행 확인
   - 실행 결과 및 로그 확인
    ```
    [2025-04-22, 15:01:56 UTC] {logging_mixin.py:188} INFO - 뭉이이(가) 8분 동안 산책했습니다!
    ```

> 💡 **체크포인트**: `produce_consume_treats` 실행 후 마지막 간식에서 반려동물 기분이 "zoomy" 또는 "bouncy"이었다면, `walking_my_pet` DAG가 자동으로 트리거되어야 합니다. 그렇지 않다면 `produce_consume_treats`를 다시 실행해볼 수 있습니다.

## 7단계: 워크플로우 분석

### 이벤트 기반 트리거 메커니즘 이해
- Kafka를 통한 비동기 통신
- Airflow의 센서를 활용한 이벤트 감지
- 조건부 워크플로우 트리거링

## 8단계: 심화 실습 (선택사항)

다음 심화 과제를 통해 이해도를 높일 수 있습니다:

### 메시지 형식 확장
- `produce_consume_treats.py` 수정하여 메시지에 추가 필드 포함
  - 반려동물 종류(강아지, 고양이 등) 추가
  - 반려동물 나이 추가
  - 간식 종류(사료, 간식 등) 추가

### 모니터링 조건 변경
- `listen_to_the_stream.py`의 필터링 조건 수정
  - 반려동물 종류에 따라 다른 조건 적용
  - 반려동물 나이에 따른 조건 추가

### 다운스트림 DAG 확장
- `walking_my_pet.py`에 기능 추가
  - 조건에 따른 분기 처리
  - 결과 저장 및 보고 기능 추가

## 9단계: 정리 및 종료

실습 완료 후 환경 정리:
```bash
# 현재 실행 중인 컨테이너 확인
docker ps

# Docker 환경 종료
cd kafka-spark-airflow
docker-compose down
```

> 💡 **체크포인트**: `docker ps` 명령 실행 후 관련 컨테이너가 모두 종료되었는지 확인합니다.

## 문제 해결 가이드

### Kafka 연결 문제
- 연결 설정 확인:
```bash
docker exec -it airflow airflow connections get kafka_default
docker exec -it airflow airflow connections get kafka_listener
```

### 토픽 관련 문제
- 토픽 상세 정보 확인:
```bash
docker exec -it kafka /usr/bin/kafka-topics --describe --topic my_topic --bootstrap-server kafka:29092
```

### DAG 실행 문제
- Airflow 웹서버 재시작:
```bash
docker restart airflow
```

## 참고 자료
- [Apache Airflow 공식 문서](https://airflow.apache.org/docs/)
- [Apache Kafka 공식 문서](https://kafka.apache.org/documentation/)
- [Astronomer Airflow-Kafka 튜토리얼](https://www.astronomer.io/guides/airflow-kafka/) 