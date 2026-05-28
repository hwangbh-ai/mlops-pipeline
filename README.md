# GKE 기반 실시간 HDFS 로그 이상 탐지 MLOps 시스템

본 리포지토리는 **GKE (Google Kubernetes Engine)** 클러스터 환경에서 HDFS 로그를 실시간으로 수집하고, **Apache Flink**와 **Feast (Redis)**를 이용하여 밀리초(ms) 단위로 피처를 처리한 뒤, **KServe**를 활용해 이상 징후를 초저지연으로 탐지하며, **Prometheus + Grafana** 통합 관제 모니터링을 지원하는 **자체 제어형(Self-Managed) MLOps 파이프라인** 구축용 템플릿입니다.

---

## 📂 프로젝트 구조 및 파일 역할

```
.
├── k8s/
│   ├── kafka-strimzi.yaml       # Strimzi Kafka 클러스터 및 raw/alert 토픽 배포서
│   ├── kafka-ui.yaml            # Kafka 웹 관제 콘솔 배포서
│   ├── redis-statefulset.yaml   # Feast Online Store용 메모리 최적화 Redis StatefulSet
│   ├── mlflow-postgres.yaml     # MLflow Tracking Server 및 PostgreSQL DB
│   ├── flink-cluster.yaml       # PyFlink 구동을 위한 Flink Session Cluster 사양
│   ├── fluent-bit-config.yaml   # HDFS Daemon 노드 로그 수집용 Fluent-bit DaemonSet
│   ├── kserve-predictor.yaml    # KServe Custom InferenceService 서빙 정의서
│   ├── prometheus-grafana.yaml  # 통합 관제 모니터링 Prometheus & Grafana 배포서 (*NEW*)
│   └── argocd-app.yaml          # GitOps 동기화를 위한 ArgoCD Application 정의서
├── flink/
│   └── hdfs_log_preprocessor.py # 10s Window 실시간 전처리 및 Redis 싱크 PyFlink 코드
├── model/
│   ├── requirements.txt         # 머신러닝 학습 및 서빙을 위한 파이썬 의존성 패키지
│   ├── predictor.py             # Feast Redis 피처 조회 및 Isolation Forest 모델 추론 KServe 래퍼
│   └── train_dummy.py           # MLflow 연계 및 Isolation Forest 훈련/등록 시뮬레이터
└── .github/workflows/
    └── mlops-pipeline.yml       # 훈련 자동화 및 GitOps 매니페스트 업데이트 GitHub Actions
```

---

## 🛠️ 1. 사전 준비사항 (Prerequisites)

이 시스템을 GKE에 성공적으로 올리기 위해서는 아래 조건들이 사전에 구성되어야 합니다.

1. **GKE 클러스터 가동**: 최소 3개 이상의 Worker Node(각 노드 vCPU 4, Memory 16GB 권장) 및 SSD 스토리지 프로비저너가 구성된 클러스터.
2. **Kubernetes CLI 도구**: 로컬 머신에 `kubectl` 및 `helm` 설치 완료.
3. **네임스페이스 사전 준비**:
   ```bash
   kubectl create namespace ingestion
   kubectl create namespace processing
   kubectl create namespace mlops
   kubectl create namespace ml-serving
   kubectl create namespace argocd
   kubectl create namespace monitoring # 모니터링 네임스페이스 추가 (*NEW*)
   ```

---

## 🚀 2. GKE 인프라 배포 절차 (Step-by-Step)

자체 제어형 인프라 컴포넌트들을 GKE에 순차적으로 적용합니다.

### Step 2.1: Kubernetes Operators 설치
Strimzi(Kafka), Flink 및 KServe 구동을 위해 Operators를 먼저 설치해야 합니다.

```bash
# 1. Strimzi Kafka Operator 설치
helm repo add strimzi https://strimzi.io/charts/
helm repo update
helm install strimzi-kafka-operator strimzi/strimzi-kafka-operator -n ingestion

# 2. Flink Kubernetes Operator 설치
helm repo add flink-operator-repo https://downloads.apache.org/flink/flink-kubernetes-operator-1.7.0/
helm repo update
helm install flink-kubernetes-operator flink-operator-repo/flink-kubernetes-operator \
  -n processing --set webhook.create=false

# 3. Cert-Manager 및 Knative/KServe 설치 (KServe 동작 필수 조건)
kubectl apply -f https://github.com/cert-manager/cert-manager/releases/download/v1.12.0/cert-manager.yaml
# (Knative Serving 및 KServe Operator 설치는 공식 문서를 가이드를 따르거나 기본 Helm 배포 권장)
```

---

### Step 2.2: 인프라 컴포넌트 YAML 적용
 Operators 설치가 완료되면, 본 리포지토리의 `k8s/` 폴더 내 매니페스트를 적용합니다.

```bash
# 1. Kafka Cluster & Topics 배포
kubectl apply -f k8s/kafka-strimzi.yaml

# 2. Web GUI 기반 Kafka 모니터링 콘솔 배포
kubectl apply -f k8s/kafka-ui.yaml

# 3. Feast Online Store용 Redis 배포
kubectl apply -f k8s/redis-statefulset.yaml

# 4. MLflow 메타데이터 DB 및 Tracking Server 배포
kubectl apply -f k8s/mlflow-postgres.yaml

# 5. PyFlink 실행용 Flink Cluster 배포
kubectl apply -f k8s/flink-cluster.yaml

# 6. 통합 모니터링 Prometheus & Grafana 배포 (*NEW*)
kubectl apply -f k8s/prometheus-grafana.yaml
```

---

### Step 2.3: HDFS 로그 수집 Fluent-bit 설치
HDFS를 운영 중인 DataNode들에 Fluent-bit DaemonSet을 배포하여 실시간 수집을 개시합니다.

```bash
kubectl apply -f k8s/fluent-bit-config.yaml
```

---

## 🧠 3. ML 모델 학습 및 MLflow 등록

실시간 예측 엔진(KServe)이 바라볼 머신러닝 아티팩트를 훈련하여 MLflow Model Registry에 업로드합니다.

```bash
# 1. 의존 라이브러리 설치
pip install -r model/requirements.txt

# 2. GKE 내부 MLflow Server 포트포워딩
kubectl port-forward svc/mlflow-server 5000:5000 -n mlops &

# 3. 로컬에서 가상 데이터 학습 및 모델 등록 스크립트 기동
export MLFLOW_TRACKING_URI="http://localhost:5000"
python3 model/train_dummy.py
```
* 웹 브라우저에서 `http://localhost:5000`에 접속하여 **hdfs-anomaly-model** 버전이 생성 및 등록되었는지 확인합니다.
* 이 단계가 끝나면 `model/model.joblib` 모델 파일이 로컬 디렉토리에도 백업 생성됩니다.

---

## ⚡ 4. PyFlink 실시간 전처리 Job 제출

Kafka 스트림으로부터 실시간으로 피처를 윈도우 집계하고 Redis 및 KServe를 실시간으로 갱신하는 분석 엔진을 구동합니다.

```bash
# 1. PyFlink 코드를 GKE Flink JobManager 내부로 전송
kubectl cp flink/hdfs_log_preprocessor.py processing/hdfs-log-flink-cluster-jobmanager-0:/tmp/

# 2. Job 실행 명령 전달 (Detach 모드)
kubectl exec -it hdfs-log-flink-cluster-jobmanager-0 -n processing -- \
  flink run -py /tmp/hdfs_log_preprocessor.py -d
```
* **동작 점검**: `kubectl port-forward svc/hdfs-log-flink-cluster-rest 8081:8081 -n processing` 실행 후, `http://localhost:8081` Flink Web UI 상에서 Preprocessor 작업이 `RUNNING` 상태인지 관찰합니다.

---

## 🌐 5. KServe 실시간 모델 추론 서비스 배포

### ArgoCD GitOps를 통한 자동 배포 (권장)
1. GKE에 ArgoCD를 배포하고 `kubectl apply -f k8s/argocd-app.yaml`을 선언합니다.
2. Git 리포지토리에 커밋이 발생하면, GitHub Actions(`mlops-pipeline.yml`)가 자동으로 신규 등록된 모델 주소로 매니페스트를 교체하고, ArgoCD가 KServe 컨테이너를 GKE 프로덕션에 무중단(Canary) 자동 배포합니다.

### 수동 배포 및 강제 동기화 (검증용)
```bash
kubectl apply -f k8s/kserve-predictor.yaml
```

---

## 📊 6. 통합 모니터링 대시보드(Grafana) 조회 (*NEW*)

시스템의 전체 인프라 부하 및 모델 예측 성공율, 처리 지연 시간 등을 모니터링합니다.

```bash
# 1. GKE Grafana 서비스 포트포워딩
kubectl port-forward svc/grafana-service 3000:80 -n monitoring &
```
* **브라우저 접속**: `http://localhost:3000`으로 접속합니다.
* **기본 로그인 정보**: ID: `admin`, PW: `admin123`
* **메트릭 관제**: 이미 프로비저닝된 `Prometheus` 데이터소스를 바탕으로 `KServe Predictor Latency`, `Flink Checkpoint Time`, `Redis Memory Usage` 등을 실시간 시각화 대시보드에서 조회할 수 있습니다.

---

## 🧪 7. 종단간(End-to-End) 파이프라인 연동 테스트

정상 및 이상 HDFS 로그 이벤트를 임의 주입하여 전체 파이프라인의 전파 흐름을 실시간 검증합니다.

### Step 7.1: 가상 Kafka Producer 가동
```bash
kubectl run kafka-producer -ti --image=strimzi/kafka:latest-kafka-3.4.0 -n ingestion --rm=true --restart=Never -- \
  bin/kafka-console-producer.sh --bootstrap-server hdfs-kafka-cluster-kafka-bootstrap:9092 --topic hdfs-raw-logs
```

### Step 7.2: 실시간 테스트 로그 주입
아래 로그 데이터를 입력 세션 창에 직접 복사하여 입력해 봅니다.

```json
// 1. 정상 상태 로그 (INFO)
{"timestamp": "2026-05-28 11:00:00", "level": "INFO", "node_id": "datanode-05", "message": "Receiving block blk_12345", "epoch_ms": 1780021200000}

// 2. 이상 상태 로그 (동일 노드 ERROR 메타 급증 시뮬레이션)
{"timestamp": "2026-05-28 11:00:01", "level": "ERROR", "node_id": "datanode-05", "message": "Failed to write block blk_123", "epoch_ms": 1780021201000}
{"timestamp": "2026-05-28 11:00:02", "level": "ERROR", "node_id": "datanode-05", "message": "Failed to write block blk_123", "epoch_ms": 1780021202000}
// (연달아 10회 이상 붙여넣기 진행)
```

### Step 7.3: 동작 전파 확인
1. **Redis 피처 업데이트**: Redis Container에 들어가 피처가 정상 누적되는지 조회합니다.
   ```bash
   kubectl exec -it redis-0 -n processing -- redis-cli hgetall feast_features:node:datanode-05
   ```
2. **KServe 실시간 예측 확인**: KServe Pod 로그를 추적하여 이상 탐지 판정이 발생했는지 검출합니다.
   ```bash
   kubectl logs -l app=hdfs-anomaly-detector -n ml-serving
   # 출력 결과 예시: "is_anomaly": true, "anomaly_score": 0.895
   ```
