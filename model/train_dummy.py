import os
import logging
import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
import mlflow
import mlflow.sklearn

# 로깅 설정
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("HDFSTrainingPipeline")

# MLflow 트래킹 서버 URL (GKE 클러스터 내부 또는 외부 URL 세팅 가능)
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow-server.mlops.svc.cluster.local:5000")
mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
mlflow.set_experiment("hdfs-anomaly-detection-experiment")

def generate_mock_data() -> pd.DataFrame:
    """Feast Offline Store로부터 추출된 것과 동일한 형태의 HDFS 로그 모의 피처 생성"""
    logger.info("Extracting mock features (simulating Feast Offline Store BigQuery)...")
    np.random.seed(42)
    
    # 정상 상황 로그 데이터 생성 (에러는 거의 없고 일반 INFO 로그 위주)
    normal_data = {
        "error_count_5m": np.random.poisson(lam=0.5, size=900), # 5분간 평균 0.5회 에러
        "info_count_5m": np.random.poisson(lam=50, size=900)    # 5분간 평균 50회 INFO 로그
    }
    df_normal = pd.DataFrame(normal_data)
    
    # 이상 상황 데이터 생성 (에러가 폭발하는 형태)
    anomaly_data = {
        "error_count_5m": np.random.poisson(lam=25, size=100),  # 5분간 평균 25회 에러 폭증
        "info_count_5m": np.random.poisson(lam=10, size=100)    # 5분간 INFO는 상대적으로 줄어듬
    }
    df_anomaly = pd.DataFrame(anomaly_data)
    
    # 결합
    df_total = pd.concat([df_normal, df_anomaly], ignore_index=True)
    return df_total

def main():
    logger.info("Starting Offline Training Pipeline for HDFS Log Anomaly Detection...")
    
    # 1. 피처 데이터 확보
    df = generate_mock_data()
    X = df[["error_count_5m", "info_count_5m"]].values
    
    # 2. MLflow 실험 트래킹 세션 시작
    with mlflow.start_run(run_name="Isolation-Forest-Baseline"):
        
        # 하이퍼파라미터 정의 및 기록
        contamination = 0.1 # 전체 중 약 10%를 이상치로 추정하도록 모델 튜닝
        n_estimators = 100
        max_samples = 'auto'
        
        mlflow.log_param("model_type", "IsolationForest")
        mlflow.log_param("contamination", contamination)
        mlflow.log_param("n_estimators", n_estimators)
        mlflow.log_param("max_samples", max_samples)
        
        # 3. Isolation Forest 비지도학습 모델 학습
        logger.info(f"Fitting Isolation Forest model (contamination={contamination})...")
        model = IsolationForest(
            contamination=contamination,
            n_estimators=n_estimators,
            max_samples=max_samples,
            random_state=42
        )
        model.fit(X)
        
        # 4. 성능 평가 및 메트릭 기록
        # 정상 상황(0~900 인덱스)과 이상 상황(900~1000 인덱스)에 대해 모의 예측 검증
        predictions = model.predict(X)
        
        # -1 이면 이상치로 예측함
        detected_anomalies = np.sum(predictions == -1)
        mlflow.log_metric("total_records", len(X))
        mlflow.log_metric("detected_anomalies", detected_anomalies)
        
        # 임의의 성능 점수 계산 및 로깅
        normal_correct = np.sum(predictions[:900] == 1) / 900.0
        anomaly_correct = np.sum(predictions[900:] == -1) / 100.0
        
        mlflow.log_metric("normal_class_accuracy", normal_correct)
        mlflow.log_metric("anomaly_class_accuracy", anomaly_correct)
        
        logger.info(f"Training completed. Normal Accuracy: {normal_correct:.2%}, Anomaly Detection Rate: {anomaly_correct:.2%}")
        
        # 5. 모델 저장 및 아티팩트 등록 (MLflow Model Registry)
        local_model_dir = os.path.dirname(__file__)
        local_model_path = os.path.join(local_model_dir, "model.joblib")
        
        # 로컬 직렬화 저장 (KServe 서빙에서 테스트 시 즉시 로드 가능하게 준비)
        joblib.dump(model, local_model_path)
        logger.info(f"Saved local model file to {local_model_path}")
        
        # MLflow 아티팩트로 MLflow Registry에 등록
        mlflow.sklearn.log_model(
            sk_model=model,
            artifact_path="model",
            registered_model_name="hdfs-anomaly-model"
        )
        logger.info("Successfully registered model in MLflow Model Registry.")

if __name__ == "__main__":
    main()
