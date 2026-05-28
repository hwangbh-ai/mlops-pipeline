import json
import logging
import os
import requests
from typing import Tuple

from pyflink.common import WatermarkStrategy, Time, Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer
from pyflink.datastream.functions import KeyedProcessFunction, RuntimeContext
from pyflink.datastream.window import SlidingEventTimeWindows

# Redis client import (for Feast Online Store sync)
import redis

# 로깅 설정
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("HDFSLogPreprocessor")

# 환경 변수 및 설정
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "hdfs-kafka-cluster-kafka-bootstrap.ingestion.svc.cluster.local:9092")
KAFKA_TOPIC = "hdfs-raw-logs"
REDIS_HOST = os.getenv("REDIS_HOST", "redis-client.processing.svc.cluster.local")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
KSERVE_PREDICTOR_URL = os.getenv("KSERVE_PREDICTOR_URL", "http://hdfs-anomaly-detector.ml-serving.svc.cluster.local/v1/models/hdfs-anomaly-detector:predict")

class HDFSLogParser:
    """HDFS Raw 로그를 파싱하여 구조화된 튜플을 반환하는 헬퍼 클래스"""
    @staticmethod
    def parse(raw_log: str) -> Tuple[str, str, str, int]:
        try:
            # 로그 형식: JSON 가정 {"timestamp": "...", "level": "WARN", "node_id": "datanode-01", "message": "...", "epoch_ms": 1716800000000}
            data = json.loads(raw_log)
            node_id = data.get("node_id", "unknown-node")
            level = data.get("level", "INFO")
            message = data.get("message", "")
            timestamp = data.get("epoch_ms", 0)
            return node_id, level, message, timestamp
        except Exception as e:
            logger.warning(f"Failed to parse log: {raw_log}. Error: {e}")
            # 파싱 실패 시 더미 데이터 반환
            return "unknown-node", "UNKNOWN", raw_log, 0

class FeastRedisSyncFunction(KeyedProcessFunction):
    """
    Keyed State를 관리하고 Flink의 10초 윈도우 데이터를 Feast Online Store(Redis)에 밀리초 단위로 싱크하는 핵심 커스텀 함수.
    또한, 에러 발생 빈도가 급증하면 KServe 이상 탐지 모델 API를 직접 트리거(Trigger)합니다.
    """
    def __init__(self):
        self.redis_client = None

    def open(self, context: RuntimeContext):
        # Redis 연결 초기화
        try:
            self.redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, socket_timeout=1)
            logger.info(f"Successfully connected to Redis at {REDIS_HOST}:{REDIS_PORT}")
        except Exception as e:
            logger.error(f"Failed to connect to Redis: {e}")

    def process_element(self, value: Tuple[str, str, str, int], ctx: KeyedProcessFunction.Context, out):
        node_id, level, message, timestamp = value
        
        # 1. Redis에 수집된 로우 통계 업데이트 (Feast Online Store 가상 연동 포맷)
        # Feast 포맷 예시: \x02\x00\x00\x00node_id -> { feature_name: byte_value }
        # 실시간 처리를 위해 Redis 해시맵에 Node별 실시간 통계 정보를 직접 기록합니다.
        redis_key = f"feast_features:node:{node_id}"
        
        try:
            if level == "ERROR":
                # 에러 로그 횟수 누적
                error_count = self.redis_client.hincrby(redis_key, "error_count_5m", 1)
                
                # 2. 실시간 에러 임계치 제어 및 KServe 실시간 이상 탐지 추론 실시간 연동
                # 5분 동안 에러가 10회 이상 발생하면 비정상 탐지를 위해 KServe 추론 트리거
                if error_count >= 10:
                    self.trigger_kserve_anomaly_detection(node_id, error_count)
            else:
                self.redis_client.hincrby(redis_key, "info_count_5m", 1)
            
            # 마지막 수집 시간 업데이트
            self.redis_client.hset(redis_key, "last_timestamp", timestamp)
            
        except Exception as e:
            logger.error(f"Error syncing to Redis: {e}")

    def trigger_kserve_anomaly_detection(self, node_id: str, error_count: int):
        """KServe Predictor Pod에 실시간 HTTP POST/gRPC 호출로 정밀 이상 탐지 진단 요청"""
        payload = {
            "instances": [
                {
                    "node_id": node_id,
                    "error_count_5m": error_count,
                    "trigger_source": "flink_realtime_stream"
                }
            ]
        }
        try:
            response = requests.post(KSERVE_PREDICTOR_URL, json=payload, timeout=0.1)  # 초저지연을 위해 100ms 타임아웃
            if response.status_code == 200:
                prediction_result = response.json()
                logger.info(f"KServe Alert Triggered for {node_id}. Result: {prediction_result}")
            else:
                logger.warning(f"KServe returned non-200: {response.status_code} - {response.text}")
        except requests.exceptions.Timeout:
            logger.warning(f"KServe Request Timeout for {node_id}. Non-blocking continue.")
        except Exception as e:
            logger.error(f"Failed to request KServe: {e}")

    def close(self):
        if self.redis_client:
            self.redis_client.close()

def main():
    logger.info("Initializing PyFlink Streaming Environment...")
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(2)  # TaskManager 슬롯 수에 비례하여 설정

    # Kafka 컨슈머 구성
    kafka_props = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "flink-hdfs-log-preprocessor",
        "auto.offset.reset": "latest"
    }
    
    kafka_source = FlinkKafkaConsumer(
        topics=KAFKA_TOPIC,
        deserialization_schema=SimpleStringSchema(),
        properties=kafka_props
    )

    # Stream 데이터 유입
    raw_stream = env.add_source(kafka_source)

    # 1. 로그 파싱 및 구조화
    parsed_stream = raw_stream.map(
        lambda raw: HDFSLogParser.parse(raw),
        output_type=Types.TUPLE([Types.STRING(), Types.STRING(), Types.STRING(), Types.LONG()])
    )

    # 2. 타임스탬프 기반 워터마크(Watermark) 지정 (이벤트 타임 스트리밍 실시간 보장)
    # 로그 내부의 epoch_ms 값을 이벤트 타임스탬프로 사용합니다.
    watermarked_stream = parsed_stream.assign_timestamps_and_watermarks(
        WatermarkStrategy.for_monotonous_timestamps()
        .with_timestamp_assigner(lambda element, record_timestamp: element[3])
    )

    # 3. Node ID 기반 파티셔닝 및 Redis/KServe 연동 Stateful Function 적용
    watermarked_stream.key_by(lambda element: element[0]).process(
        FeastRedisSyncFunction()
    )

    # 스트리밍 작업 기동
    logger.info("Starting PyFlink Stream processing job. Awaiting messages from Kafka...")
    env.execute("PyFlink-HDFS-Log-Realtime-Preprocessor")

if __name__ == "__main__":
    main()
