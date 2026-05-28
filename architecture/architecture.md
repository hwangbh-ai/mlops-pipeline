# GKE 기반 Real-Time MLOps HDFS 로그 이상 탐지 아키텍처 정의서

본 문서는 GKE(Google Kubernetes Engine) 내에 **자체 제어(Self-Managed) 방식**으로 구축된 실시간 HDFS 로그 이상 탐지 MLOps 시스템의 논리적/물리적 아키텍처와 상세 설계 내용을 기술합니다.

---

## 1. 🏗️ 전체 시스템 아키텍처 (Architecture Topology)

이 시스템은 로그의 실시간 수집, 스트림 처리, 마이크로초 단위의 피처 적재, 서버리스 ML 서빙, 그리고 **통합 모니터링 및 관측성(Prometheus + Grafana)**과 CI/CD 배포 자동화에 이르기까지 완벽히 격리된 쿠버네티스 네이티브 구조를 지닙니다.

```mermaid
graph TD
    %% 외부 엔티티
    Git[GitHub Repos: Code & Manifest] -->|Code Push Trigger| GHA[GitHub Actions CI/CD]
    GHA -->|Update Manifest| Git

    %% GKE 클러스터 내부 네임스페이스 격리
    subgraph GKE Cluster [Google Kubernetes Engine]
        
        %% 1. Ingestion Namespace
        subgraph NS_Ingestion [Namespace: ingestion]
            Fluent[Fluent-bit DaemonSet] -->|HDFS Logs Tailing| Kafka[Strimzi Kafka Broker Cluster]
            KafkaUI[Provectus Kafka-UI] -.->|Topic & Message Monitoring| Kafka
        end

        %% 2. Processing Namespace
        subgraph NS_Processing [Namespace: processing]
            Kafka -->|Event-Time Streaming| Flink[Apache Flink Session Cluster]
            Flink -->|Read/Write Real-time Features| Redis[(Redis StatefulSet - Feast Online Store)]
        end

        %% 3. ML Serving Namespace
        subgraph NS_Serving [Namespace: ml-serving]
            Redis <-->|gRPC Online Feature Fetch| KServe[KServe Predictor Pods]
            KServe -->|Publish Detections| KafkaAlerts[Kafka Topic: anomaly-alerts]
        end

        %% 4. MLOps Namespace
        subgraph NS_MLOps [Namespace: mlops]
            KFP[Kubeflow Pipelines] -->|Extract Batch Logs| GcsStore[(GCS / Local PV)]
            KFP -->|Train / Optimize| MLflow[MLflow Tracking Server]
            MLflow -->|Metadata Store| Pg[(PostgreSQL StatefulSet)]
        end

        %% 5. GitOps Namespace
        subgraph NS_GitOps [Namespace: argocd]
            ArgoCD[ArgoCD Controller] <-->|Poll Manifests & Sync| Git
            ArgoCD -->|Canary Deploy / Sync| KServe
        end

        %% 6. Monitoring Namespace (신규 추가)
        subgraph NS_Monitoring [Namespace: monitoring]
            Prometheus[Prometheus Server] -->|Scrape Metrics| KServe
            Prometheus -->|Scrape Metrics| Flink
            Prometheus -->|Scrape Metrics| Kafka
            Prometheus -->|Scrape Metrics| Redis
            Grafana[Grafana Dashboard] -->|Query Data| Prometheus
        end

    end

    classDef gcp fill:#4285F4,stroke:#333,stroke-width:1px,color:#fff;
    classDef k8s fill:#326CE5,stroke:#333,stroke-width:1px,color:#fff;
    classDef storage fill:#34A853,stroke:#333,stroke-width:1px,color:#fff;
    classDef gitops fill:#EA4335,stroke:#333,stroke-width:1px,color:#fff;
    classDef monitor fill:#FF9900,stroke:#333,stroke-width:1px,color:#fff;

    class Fluent,Kafka,Flink,KServe,ArgoCD k8s;
    class GcsStore,Pg,Redis storage;
    class GHA,Git gitops;
    class Prometheus,Grafana monitor;
```

---

## 2. 🔌 컴포넌트별 상세 역할 및 기술 명세 (Component Specifications)

### A. ingestion (수집 및 버퍼링 영역)
* **Fluent-bit DaemonSet (`fluent-bit-config.yaml`)**:
  * 각 HDFS 호스트 노드에 파일 바인딩 마운트로 상주하며 `/var/log/hadoop/hdfs/*.log` 경로의 신규 로그를 실시간으로 미세 밀리초 단위로 추적(Tailing)합니다.
  * HDFS 표준 에러/정보 로그 형식을 전용 정규식(Regex Parser)으로 구조화하여 JSON 메시지 포맷으로 Kafka에 유입시킵니다.
* **Strimzi Apache Kafka (`kafka-strimzi.yaml`)**:
  * GKE SSD Persistent Volume(PD-SSD) 스토리지 클래스를 바인딩하여 급격히 증가하는 원시 로그에 대응하는 3-Node 고성능 메시지 브로커입니다.
  * 실시간 로그 처리를 위한 `hdfs-raw-logs` 토픽과 경고 발생 이벤트를 위한 `anomaly-alerts` 토픽을 관리합니다.
* **Provectus Kafka-UI (`kafka-ui.yaml`)**:
  * 카프카 상태 모니터링을 담당하는 웹 대시보드로, GKE 내부 파이프라인의 입출력 로그를 시각적으로 직접 확인 가능하게 합니다.

### B. processing (초저지연 실시간 연산 영역)
* **Apache Flink (`flink-cluster.yaml`)**:
  * **밀리초 단위 이벤트 시간(Event-Time) 윈도우** 처리를 책임지는 상태 보존형(Stateful) 스트림 엔진입니다.
  * 순서가 뒤바뀌어 유입될 수 있는 로그 문제를 해결하기 위해 Watermark를 지정하고, 각 HDFS Node ID별 키 파티셔닝(KeyBy)을 수행하여 최근 10초 슬라이딩 윈도우 기반 통계 피처를 가공합니다.
* **Redis StatefulSet (`redis-statefulset.yaml`)**:
  * **Feast Online Store**로서의 실시간 백엔드로 활용됩니다.
  * 메모리가 초과될 시 예측에 불필요한 오래된 과거 피처를 자동으로 정리하도록 `allkeys-lru` 한계 정책이 GKE 내부 Config 사양에 엄격히 명시되어 성능 저하를 방지합니다.

### C. ml-serving (서버리스 머신러닝 영역)
* **KServe Custom InferenceService (`kserve-predictor.yaml` / `predictor.py`)**:
  * Flink 스트림 엔진으로부터 노드의 에러 급증 트리거 gRPC/HTTP 호출을 받으면, Feast 온라인 스토어(Redis)로부터 해당 노드의 종합 피처를 즉시 **Fetch**하여 Isolation Forest ML 모델에 주입합니다.
  * Knative 및 KEDA 스케일링 정책에 연계되어 시스템 리소스를 매우 효율적으로 제어합니다.

### D. mlops & argocd (실험 추적 및 GitOps CI/CD 영역)
* **MLflow & PostgreSQL StatefulSet (`mlflow-postgres.yaml`)**:
  * 학습된 모델을 중앙 집중형 레지스트리에 보관하고 훈련 메트릭을 기록하는 허브입니다. GCP Cloud Storage(GCS)를 아티팩트 루트 백엔드로 공유합니다.
* **ArgoCD (`argocd-app.yaml`)**:
  * GitOps 리포지토리의 리소스 상태와 GKE 내 서빙 리소스 상태를 동기화하여 수동 개입 없는 안전한 배포를 보장합니다.

### E. monitoring (통합 관측성 및 실시간 관제 영역) - *NEW*
* **Prometheus Server (`prometheus-grafana.yaml`)**:
  * KServe의 추론 속도 및 처리량, Flink의 스트림 지연시간(Checkpoint/Processing Time), Redis 메모리 사용률, Kafka의 Topic Lag 등의 시계열 데이터를 Kubernetes 서비스 디스커버리를 통해 자동으로 스크랩(Scrape)하여 저장합니다.
* **Grafana Dashboard (`prometheus-grafana.yaml`)**:
  * 프로비저닝된 Prometheus 데이터 소스를 기반으로 통합 관제 대시보드를 구축합니다. 모델의 이상 탐지 성공율, 시스템 SLA, 지연 시간의 실시간 추이를 한 눈에 볼 수 있는 중앙 제어 탑 역할을 담당합니다.

---

## 🔄 3. 실시간 데이터 전파 흐름도 (End-to-End Data Flow)

HDFS 로그 발생 시점부터 이상 징후 알람이 검출되고 모니터링 대시보드에 시각화되기까지 데이터가 이동하는 파이프라인 흐름입니다.

```
1. [HDFS Node] ──(Log Line 생성)──> [Fluent-bit DaemonSet]
                                          │
                                          ▼ (정규식 파싱 및 JSON 전송)
2. [GKE Kafka Broker] ────────────────────┼──> [Topic: hdfs-raw-logs]
                                          │
                                          ▼ (Sub-second Event Ingestion)
3. [Apache Flink Processing] ─────────────┼──> [Event-Time 10s Window 집계]
                                          │     │ (Flink 메트릭 노출 -> Port 9249)
                                          │     ▼
                                          │  [Prometheus] <─── (Scrape Metrics)
                                          │     │
                                          │     ▼
                                          │  [Grafana Dashboard 실시간 갱신]
                                          │
                                          ├───(A) Feast Online Store (Redis)에 피처 기록
                                          │
                                          └───(B) 에러 급증 시 KServe Predictor API 직접 트리거 (gRPC/HTTP)
                                                     │ (KServe 메트릭 노출 -> Port 8080)
                                                     ▼
                                            [KServe Anomaly Predictor]
                                                     │ (Feast 온라인 Redis 피처 Fetch)
                                                     ▼
                                            [Inference Result] ──> "is_anomaly": true / Score: 0.8924
                                                     │
                                                     ▼ (Alert 생성)
                                            [Kafka Alert Topic] ──> [Slack / PagerDuty / Grafana Alert]
```

---

## 🔒 4. 보안 및 안정성 아키텍처 가이드 (Security & Resilience)

1. **네임스페이스(Namespace) 기반 완전 격리**:
   수집(`ingestion`), 전처리(`processing`), 모델 서빙(`ml-serving`), MLOps 인프라(`mlops`), GitOps(`argocd`), 그리고 모니터링(`monitoring`)을 별도 Namespace로 격리하고 NetworkPolicy를 지정하여 보안 위협 발생 시 영향을 최소화합니다.
2. **State & DB 이중화 백업**:
   GKE 내부의 PostgreSQL 데이터베이스는 볼륨 스냅샷 스케줄러를 적용하여 GCS(Google Cloud Storage) 버킷으로 상시 콜드 백업을 전송하여 메타데이터 소실을 원천 차단합니다.
3. **자원 간섭 방지 (Resource Separation)**:
   데이터를 전처리하는 Flink 스트리밍 워커 Pod(`TaskManager`)와 KServe 서빙 컨테이너 Pod, 그리고 모니터링을 관장하는 Prometheus 컨테이너는 서로 다른 물리 노드 그룹에 예약(NodeAffinity 지정)되도록 설계하여 노드의 CPU/GPU 병목이 상호 전이되지 않도록 보장합니다.
