import json
import logging
import os
from typing import Dict

import joblib
import numpy as np
import redis
from kserve import KFModel

# 로깅 설정
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("HDFSAnomalyPredictor")

REDIS_HOST = os.getenv("REDIS_HOST", "redis-client.processing.svc.cluster.local")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

class HDFSAnomalyPredictor(KFModel):
    """
    KServe Custom Predictor.
    PyFlink가 Redis(Feast Online Store)에 기록해둔 실시간 피처를 직접 Fetch하여,
    Isolation Forest 모델 기반으로 HDFS 로그 이상 여부를 실시간으로 예측합니다.
    """
    def __init__(self, name: str):
        super().__init__(name)
        self.name = name
        self.model = None
        self.redis_client = None
        self.ready = False

    def load(self) -> bool:
        """모델 아티팩트 로드 및 Redis 커넥션 수립"""
        logger.info("Loading HDFS Anomaly Detection Model...")
        
        # MLflow나 GitOps 파이프라인을 통해 배포된 model.joblib 파일을 로드합니다.
        # KServe 환경에서는 보통 /mnt/models 디렉토리에 모델 아티팩트가 다운로드되어 주입됩니다.
        model_path = os.getenv("JOBLIB_MODEL_PATH", "/mnt/models/model.joblib")
        
        if not os.path.exists(model_path):
            # 로컬 개발/테스트 환경 대응용 백업 가상 모델 생성 로직
            logger.warning(f"Model path {model_path} not found. Using local fallback.")
            model_path = os.path.join(os.path.dirname(__file__), "model.joblib")
        
        try:
            self.model = joblib.load(model_path)
            logger.info("Successfully loaded model file.")
        except Exception as e:
            logger.error(f"Failed to load model file from {model_path}: {e}")
            # 서빙 중단을 방지하기 위해 더미 모델 객체라도 유지
            self.model = None

        # Feast Online Store를 모킹하거나 Redis에 직접 초고속 피처 룩업 수행을 위한 연결
        try:
            self.redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, socket_timeout=1)
            logger.info(f"Predictor connected to Feast Redis at {REDIS_HOST}:{REDIS_PORT}")
        except Exception as e:
            logger.error(f"Failed to connect Redis: {e}")
            
        self.ready = True
        return self.ready

    def predict(self, payload: Dict, headers: Dict[str, str] = None) -> Dict:
        """KServe 실시간 이상 탐지 추론 엔드포인트"""
        # payload 형식 예시: {"instances": [{"node_id": "datanode-01", "error_count_5m": 12}]}
        instances = payload.get("instances", [])
        results = []

        for instance in instances:
            node_id = instance.get("node_id", "unknown-node")
            
            # 1. Feast Online Store (Redis)로부터 해당 노드의 실시간 피처를 직접 초고속 룩업
            redis_key = f"feast_features:node:{node_id}"
            
            error_count_5m = 0
            info_count_5m = 0
            
            try:
                if self.redis_client and self.redis_client.exists(redis_key):
                    features = self.redis_client.hgetall(redis_key)
                    # 바이트 데이터를 디코딩하여 추출
                    error_count_5m = int(features.get(b"error_count_5m", 0))
                    info_count_5m = int(features.get(b"info_count_5m", 0))
                else:
                    # Redis에 피처가 아직 적재되지 않은 경우 인입된 payload 자체 값 사용 백업
                    error_count_5m = int(instance.get("error_count_5m", 0))
                    info_count_5m = int(instance.get("info_count_5m", 0))
            except Exception as e:
                logger.error(f"Error fetching online features for {node_id}: {e}")
                # 에러 시 기본값 사용
                error_count_5m = int(instance.get("error_count_5m", 0))

            # 2. 모델 인풋용 피처 벡터(Feature Vector) 구성
            # 학습 시 사용한 피처 포맷: [error_count_5m, info_count_5m]
            feature_vector = np.array([[error_count_5m, info_count_5m]])

            # 3. ML 추론 실행 (Isolation Forest)
            is_anomaly = False
            anomaly_score = 0.0
            
            if self.model:
                try:
                    # scikit-learn Isolation Forest: 
                    # decision_function은 값이 낮을수록(음수일수록) 이상치를 강하게 지시함
                    raw_score = self.model.decision_function(feature_vector)[0]
                    prediction = self.model.predict(feature_vector)[0]
                    
                    # -1 이면 이상(Anomaly), 1 이면 정상(Normal)
                    is_anomaly = bool(prediction == -1)
                    
                    # 점수를 0~1 범위의 Anomaly Probability/Score로 변환 (음수가 강할수록 1.0에 수렴하도록 보정)
                    anomaly_score = float(1.0 - (raw_score + 0.5)) 
                    anomaly_score = max(0.0, min(1.0, anomaly_score))
                except Exception as e:
                    logger.error(f"Prediction inference failed: {e}")
                    is_anomaly = (error_count_5m > 15) # 모델 에러 시 단순 임계값 하드코딩 대응
                    anomaly_score = 0.5
            else:
                # 모델 로드 실패 시 임시 룰베이스 판단 수행
                is_anomaly = (error_count_5m > 15)
                anomaly_score = 0.9 if is_anomaly else 0.1

            # 결과 보관
            results.append({
                "node_id": node_id,
                "is_anomaly": is_anomaly,
                "anomaly_score": round(anomaly_score, 4),
                "features": {
                    "error_count_5m": error_count_5m,
                    "info_count_5m": info_count_5m
                }
            })

        return {"predictions": results}

if __name__ == "__main__":
    # KServe 라이브러리 규격에 맞춰 구동
    model = HDFSAnomalyPredictor("hdfs-anomaly-detector")
    model.load()
    # KServe 서버 실행
    import kserve
    kserve.KFServer().start([model])
