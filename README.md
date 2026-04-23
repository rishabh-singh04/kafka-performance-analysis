<div align="center">

# ⚡ Kafka Performance & Edge-Case Testing Suite

**A production-grade framework for benchmarking Apache Kafka — measuring latency, throughput, failure handling, and consumer lag under real-world load conditions.**

[![Python](https://img.shields.io/badge/Python-3.8%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.0%2B-231F20?style=flat-square&logo=apache-kafka&logoColor=white)](https://kafka.apache.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow?style=flat-square)](LICENSE)
[![Jupyter](https://img.shields.io/badge/Jupyter-Notebook-F37626?style=flat-square&logo=jupyter&logoColor=white)](https://jupyter.org/)

</div>

---

## 📖 Table of Contents

- [Overview](#-overview)
- [Architecture](#-architecture)
- [Test Suite Design](#-test-suite-design)
- [Prerequisites](#-prerequisites)
- [Setup & Installation](#-setup--installation)
- [Running Kafka Locally](#-running-kafka-locally)
- [Running the Experiments](#-running-the-experiments)
- [Test Coverage](#-test-coverage)
- [Performance Results](#-performance-results)
- [Troubleshooting](#-troubleshooting)
- [Contributing](#-contributing)

---

## 🎯 Overview

This project provides a comprehensive testing framework for Apache Kafka that simulates real-world event-driven architectures. It covers the full pipeline from producer to consumer, including failure recovery, DLQ routing, and exponential load testing.

### Key Features

| Feature | Description |
|---|---|
| 🔁 **Retry with Backoff** | Exponential backoff with jitter to prevent thundering herd |
| 📬 **Dead Letter Queue** | Automatic DLQ routing for exhausted retries and non-retryable errors |
| 📊 **Lag Monitoring** | Real-time consumer lag and backpressure analysis |
| 💥 **Failure Point Detection** | Exponential load testing (10 → 10,000 messages) |
| 🧪 **Edge Case Handling** | Large messages, broker failures, serialization errors |
| 📈 **Comprehensive Reporting** | Latency breakdowns, throughput metrics, production readiness report |

---

## 🏗️ Architecture

### Pipeline Overview

```
┌──────────────────────────────────────────────────────────────────┐
│                    Event-Driven Pipeline                         │
│                                                                  │
│  ┌──────────┐      ┌──────────┐      ┌──────────┐                │
│  │ Producer │─────▶│  Broker  │─────▶│ Consumer │               │
│  └──────────┘      │ Cluster  │      └────┬─────┘                │
│                    └──────────┘           │                      │
│                                           │                      │
│                         ┌─────────────────┼────────────┐         │
│                         ▼                 ▼            ▼         │
│                    [5xx / Timeout]   [4xx Error]  [Success]      │
│                         │                 │            │         │
│                         ▼                 ▼            ▼         │
│                    ┌─────────┐       ┌─────────┐  ┌─────────┐    │
│                    │  Retry  │       │   DLQ   │  │Response │    │
│                    │  Topic  │       │  Topic  │  │  Topic  │    │
│                    └────┬────┘       └─────────┘  └─────────┘    │
│                         │                                        │
│                    [Max Retries Exceeded]                        │
│                         │                                        │
│                         ▼                                        │
│                    ┌─────────┐                                   │
│                    │   DLQ   │  ← Metadata: reason, attempts     │
│                    └─────────┘                                   │
└──────────────────────────────────────────────────────────────────┘
```

### Three-Level Latency Measurement

```
┌──────────────────────────────────────────────────┐
│  L1: Producer → Broker (ACK Latency)             │
│  Producer sends ──▶ Broker confirms (acks='all') │
│  📊 ~3ms average                                 │
└──────────────────────────────────────────────────┘
                        │
                        ▼
┌──────────────────────────────────────────────────┐
│  L2: Consumer Processing                         │
│  Receive ──▶ Business Logic ──▶ Route Outcome    │
│  📊 ~0.08ms average (sub-millisecond)            │
└──────────────────────────────────────────────────┘
                        │
                        ▼
┌──────────────────────────────────────────────────┐
│  L3: End-to-End Latency                          │
│  Producer send_ts ──▶ Final consumer outcome     │
│  📊 ~10–16s (includes retry backoff)             │
└──────────────────────────────────────────────────┘
```

---

## 🧪 Test Suite Design

### Error Classification & Routing

```
Error Occurs
    ├── Retryable? (5xx, timeout, broker)
    │       └── Retry Topic → Up to 3 attempts → DLQ
    └── Non-retryable? (4xx, serialization)
            └── DLQ immediately (no retries wasted)
```

### Retry Strategy: Exponential Backoff

```python
# 50ms ──▶ 100ms ──▶ 200ms (with ±10% jitter)
sleep_ms = min(BACKOFF_BASE_S * 1000 * (2 ** attempt), 2000)
jitter    = random.uniform(-0.1, 0.1) * sleep_ms
```

### Consumer Lag Mitigation

Uses a shared consumer group + `auto_offset_reset="latest"` per batch — prevents historical message pollution from skewing metrics across test runs.

---

## 📦 Prerequisites

| Requirement | Version |
|---|---|
| Python | 3.8+ |
| Java | 11+ (for Kafka broker) |
| RAM | 4 GB+ recommended |
| Disk | 2 GB+ free space |

**Python packages:** `kafka-python >= 2.0.2`, `numpy >= 1.21.0`, `jupyter`

---

## 🚀 Setup & Installation

### 1. Install Python Dependencies

```bash
python3 -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate
pip install kafka-python numpy jupyter
```

### 2. Download Apache Kafka

```bash
wget https://downloads.apache.org/kafka/3.6.1/kafka_2.13-3.6.1.tgz
tar -xzf kafka_2.13-3.6.1.tgz
cd kafka_2.13-3.6.1
```

---

## 🖥️ Running Kafka Locally

> This project uses **KRaft mode** (no Zookeeper required) — the modern standard for Kafka 3.0+.

#### Step 1: Install Kafka via Homebrew

```bash
# Install Kafka
brew install kafka

# Verify installation
kafka-topics --version
```

**Expected Output:**

```
3.6.1 (or your installed version)
```

#### Step 2: Create KRaft Configuration

Create or edit the `kraft-server.properties` file:

```bash
# Navigate to Kafka config directory
cd /opt/homebrew/etc/kafka

# Edit configuration (use nano, vim, or any editor)
nano kraft-server.properties
```

**Paste this configuration:**

```properties
# KRaft mode configuration
process.roles=broker,controller
node.id=1

# Quorum configuration
controller.quorum.voters=1@localhost:9093

# Listener configuration
listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://localhost:9093
advertised.listeners=PLAINTEXT://127.0.0.1:9092

# Inter-broker communication
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER

# Log directories
log.dirs=/tmp/kraft-combined-logs

# Replication factors (set to 1 for single-node testing)
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1

# Performance tuning
num.network.threads=3
num.io.threads=8

# Socket settings
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600
```

**Save the file** (`Ctrl+O`, `Enter`, `Ctrl+X` in nano)

#### Step 3: Generate Cluster UUID and Format Storage

```bash
# Generate a unique cluster ID
kafka-storage random-uuid
```

**Expected Output:**

```
YbDP20h3QSyBLwLt_z6tqw
```

**Copy the UUID** and use it in the next command:

```bash
# Format storage with the generated UUID (replace with your UUID)
kafka-storage format -t YbDP20h3QSyBLwLt_z6tqw -c /opt/homebrew/etc/kafka/kraft-server.properties
```

**Expected Output:**

```
Formatting /tmp/kraft-combined-logs
```

#### Step 4: Start Kafka Server

```bash
# Start Kafka in KRaft mode
kafka-server-start /opt/homebrew/etc/kafka/kraft-server.properties
```

**Expected Output:**

```
[2024-03-27 12:00:00,123] INFO [KafkaRaftServer nodeId=1] Started (kafka.server.KafkaRaftServer)
[2024-03-27 12:00:00,456] INFO [BrokerServer id=1] Transition from STARTING to STARTED (kafka.server.BrokerServer)
```

**Keep this terminal running.** Kafka is now active on `localhost:9092`.

#### Step 5: Verify Kafka is Running

Open a **new terminal** and test connectivity:

```bash
# List topics (should be empty initially)
kafka-topics --bootstrap-server localhost:9092 --list

# Check broker status
kafka-broker-api-versions --bootstrap-server localhost:9092 | head -5
```

**Expected Output:**

```
localhost:9092 (id: 1 rack: null) -> (
        ApiVersion(api_key=0, min_version=0, max_version=13, ...
)
```

#### Step 6: Create Test Topic (Optional)

```bash
# Create a test topic
kafka-topics --create --topic test-topic --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# Verify topic creation
kafka-topics --describe --topic test-topic --bootstrap-server localhost:9092
```



---

### Method 2: Windows (KRaft Mode)

```powershell
# Navigate to Kafka bin directory
cd C:\kafka\bin\windows

# Generate UUID and format storage
kafka-storage.bat format -t <UUID_FROM_RANDOM_UUID> -c ..\..\config\kraft-server.properties

# Start broker
kafka-server-start.bat ..\..\config\kraft-server.properties
```

**Verify:**

```powershell
kafka-topics.bat --bootstrap-server localhost:9092 --list
```

---

### Method 3: Docker *(Cross-Platform)*

```bash
# docker-compose.yml
cat > docker-compose.yml << 'EOF'
version: '3.8'
services:
  kafka:
    image: apache/kafka:3.6.1
    container_name: kafka-kraft
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      CLUSTER_ID: YbDP20h3QSyBLwLt_z6tqw
EOF

docker-compose up -d
docker-compose logs -f kafka    # Monitor startup
```

---

### KRaft Configuration Reference

```properties
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://localhost:9093
advertised.listeners=PLAINTEXT://127.0.0.1:9092
log.dirs=/tmp/kraft-combined-logs
offsets.topic.replication.factor=1
```

---

## ▶️ Running the Experiments

### Quick Start (Jupyter)

```bash
# 1. Ensure Kafka is running
# 2. Start Jupyter
jupyter notebook
# 3. Open kafka_performance_analysis.ipynb
# 4. Run all cells: Cell → Run All
```

### Headless Execution

```bash
jupyter nbconvert --to python kafka_performance_analysis.ipynb
python kafka_performance_analysis.py
```

### Configuration (Cell 2)

```python
BOOTSTRAP        = "localhost:9092"   # Kafka broker address
NUM_MESSAGES     = 10000              # Total messages to send
MAX_RETRIES      = 3                  # Retry attempts before DLQ
WORKERS          = 8                  # Consumer thread pool size
BACKOFF_BASE_S   = 0.05               # Base retry backoff (50ms)
```

**For a faster test run:**

```python
NUM_MESSAGES = 500
SPIKE_STEPS  = [10, 20, 50, 100, 200, 500]
```

---

## 📊 Test Coverage

16 tests across 6 categories:

### 1️⃣ Infrastructure (Tests 1–2)

| # | Test | Key Metric |
|---|---|---|
| 1 | Topic Creation Latency | Connection: ~20ms, List: ~3ms |
| 2 | Broker Retry Latency | ~100ms backoff per retry |

### 2️⃣ Core Latency (Tests 3–5)

| # | Test | Key Metric |
|---|---|---|
| 3 | Producer ACK Latency | **Avg: 3.2ms**, p99: 11ms |
| 4 | Consumer Processing | **Avg: 0.08ms**, p99: 0.4ms |
| 5 | End-to-End Latency | Avg: 10–16s (includes retries) |

### 3️⃣ Failure Handling (Tests 6–8)

| # | Test | Key Metric |
|---|---|---|
| 6 | DLQ Routing Detail | DLQ routing: ~0.3ms |
| 7 | Retry Depth Test | 3 attempts: ~350ms total |
| 8 | Fallback Execution | Broker failure + cache fallback |

### 4️⃣ Scalability & Throughput (Tests 9–11)

| # | Test | Key Metric |
|---|---|---|
| 9 | Consumer Lag & Backpressure | **Lag: 0–1 messages** |
| 10 | RPM / Throughput | **~305 msg/s, 18,300 RPM** |
| 11 | Exponential Load / Failure Point | **No failure up to 10,000 msgs** |

### 5️⃣ Edge Cases (Tests 12–14)

| # | Test | Key Metric |
|---|---|---|
| 12 | Large Message Handling | Max safe size: **500KB** |
| 13 | Error Classification | 98% classified as client errors |
| 14 | Business Logic Errors | Domain validation accuracy |

### 6️⃣ Reporting (Tests 15–16)

| # | Test | Key Metric |
|---|---|---|
| 15 | Broker Failure Simulation | Recovery time measurement |
| 16 | Final Aggregated Report | Production readiness assessment |

---

## 📈 Performance Results

### KPI Summary (10,000 Message Test)

| Metric | Observed | Benchmark | Status |
|---|---|---|---|
| Producer ACK Latency | 3.2ms avg | < 10ms | ✅ Excellent |
| Consumer Processing | 0.08ms avg | < 1ms | ✅ Excellent |
| Throughput | 305 msg/s | 100–500 msg/s | ✅ Good |
| Consumer Lag | 0–1 messages | < 100 | ✅ Excellent |
| Success Rate | 87–88% | > 95% | ⚠️ Needs Work |
| Retry Rate | 12–13% | < 2% | ⚠️ High |
| DLQ Rate | 7–8% | < 1% | ⚠️ High |

### Full Latency Breakdown

| Component | Min | Avg | p50 | p90 | p99 | Max |
|---|---|---|---|---|---|---|
| Producer ACK | 1.02ms | 3.23ms | 2.83ms | 3.86ms | 10.94ms | 97.89ms |
| Consumer Processing | 0.01ms | 0.08ms | 0.02ms | 0.06ms | 0.43ms | 159.67ms |
| Retry Backoff | 45ms | 64.69ms | 51.47ms | 103.27ms | 211.60ms | 219.67ms |
| DLQ Routing | 0.02ms | 0.27ms | 0.05ms | 0.12ms | 0.79ms | 159.67ms |
| End-to-End | 4,427ms | 10,900ms | 10,821ms | 15,704ms | 17,243ms | 25,914ms |

> **Note:** High E2E latency is dominated by retry backoff times — not a Kafka infrastructure issue.

### Scale Comparison: 500 vs 10,000 Messages

| Metric | 500 Messages | 10,000 Messages | Verdict |
|---|---|---|---|
| Producer ACK (avg) | 3.25ms | 3.23ms | ✅ Consistent |
| Consumer Processing (avg) | 0.11ms | 0.08ms | ✅ Consistent |
| Throughput | 304.2 msg/s | 304.9 msg/s | ✅ Consistent |
| E2E Latency (avg) | 16,276ms | 10,900ms | ✅ Better at scale |
| Consumer Lag | 0–1 | 0–1 | ✅ Excellent |
| Success Rate | 87.6% | 87.97% | ✅ Consistent |

**Key insight:** Performance is remarkably stable across both test sizes — demonstrating excellent horizontal scalability.

### Findings & Recommendations

#### ✅ Kafka Infrastructure: Production-Ready
- Sub-millisecond consumer processing
- Stable 305 msg/s throughput with zero degradation at 10k scale
- No failure point detected up to 10,000 message batches
- Near-zero consumer lag throughout

#### ⚠️ Application Layer: Needs Optimization
- 98% of retries are client-side validation errors (not Kafka issues)
- High E2E latency is by design (retry backoff for resilience)
- Tuning `BACKOFF_BASE_S` and `MAX_RETRIES` can significantly reduce E2E latency

**Action items:**
1. Fix application validation logic to reduce client errors toward the <2% target
2. Implement a circuit breaker for cascading failure protection
3. Add DLQ monitoring with alerts (recommended threshold: >100 messages)

---

## 🛠️ Troubleshooting

<details>
<summary><strong>Connection refused on port 9092</strong></summary>

```bash
# Check if broker is running
netstat -an | grep 9092          # macOS/Linux
netstat -an | findstr 9092       # Windows
```
Start Kafka if not running (see [Running Kafka Locally](#-running-kafka-locally)).
</details>

<details>
<summary><strong>TopicAlreadyExistsError</strong></summary>

```bash
# Delete existing topics
for topic in main-topic retry-topic dlq-topic response-topic; do
  kafka-topics --bootstrap-server localhost:9092 --delete --topic $topic
done
```
Or let the notebook handle it — it treats this as expected behavior.
</details>

<details>
<summary><strong>High consumer lag (>1000 messages)</strong></summary>

```bash
# Reset offsets to latest
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group test-group --reset-offsets --to-latest --all-topics --execute
```
</details>

<details>
<summary><strong>Test hangs or runs too slowly</strong></summary>

Reduce test size in Cell 2:

```python
NUM_MESSAGES = 500
SPIKE_STEPS  = [10, 20, 50, 100]
```
</details>

<details>
<summary><strong>KRaft storage already formatted</strong></summary>

```bash
# macOS/Linux
rm -rf /tmp/kraft-combined-logs
kafka-storage format -t $(kafka-storage random-uuid) -c kraft-server.properties

# Windows
Remove-Item -Recurse -Force C:\kafka-logs\kraft-combined-logs
kafka-storage.bat format -t <NEW_UUID> -c kraft-server.properties
```
</details>

<details>
<summary><strong>Port 9092 / 9093 already in use</strong></summary>

```bash
# macOS/Linux — kill process on port
lsof -ti:9092 | xargs kill -9
lsof -ti:9093 | xargs kill -9

# Windows
netstat -ano | findstr :9092
taskkill /PID <PID> /F
```
</details>

<details>
<summary><strong>Cluster ID mismatch after restart</strong></summary>

```bash
rm -rf /tmp/kraft-combined-logs
kafka-storage format -t $(kafka-storage random-uuid) -c kraft-server.properties
```
</details>

<details>
<summary><strong>kafka-topics: command not found (macOS)</strong></summary>

```bash
echo 'export PATH="/opt/homebrew/opt/kafka/bin:$PATH"' >> ~/.zshrc
source ~/.zshrc
```
</details>

---

## 📓 Notebooks

| Notebook | Purpose |
|---|---|
| `kafka_performance_analysis.ipynb` | Full-scale production testing (10,000 messages, all 16 tests) |
| `kafka_test_results_analysis.ipynb` | Comparative analysis — 500 vs 10k, latency charts, readiness report |

---

## 🤝 Contributing

Contributions are welcome! To get started:

1. Fork the repository
2. Create a feature branch: `git checkout -b feature/your-feature`
3. Commit your changes: `git commit -m 'Add your feature'`
4. Push and open a Pull Request

### Areas for Improvement

- Multi-broker failure simulation
- Exactly-once semantics testing
- Schema registry integration (Avro / Protobuf)
- Real-time dashboard with Plotly/Dash
- Kafka Streams testing
- Transaction coordinator testing
- Consumer rebalancing edge cases

---

## 📚 Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Kafka: The Definitive Guide](https://www.confluent.io/resources/kafka-the-definitive-guide/)
- [kafka-python Client Docs](https://kafka-python.readthedocs.io/)
