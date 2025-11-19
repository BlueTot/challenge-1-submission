# 📈 Real-Time Kafka Streaming System on Kubernetes

### *Stock Feed Producers → Kafka → Consumer → Prometheus → Grafana*

This project implements a complete **real-time streaming architecture** using Kubernetes, Kafka, Go producers, Go consumers, Prometheus, and Grafana.
It was built as part of the **Warwick Coding Society Kafka Challenge**.

The system ingests synthetic stock market data from producer pods, streams it through Kafka, consumes & decodes Protobuf messages using a Go consumer, exports custom metrics to Prometheus, and visualises live data in Grafana dashboards.

---

# 🚀 Architecture Overview

```
Producers → Kafka → Consumer → Prometheus → Grafana
```

The full data pipeline:

1. **Producers (Go)** generate stock price messages (`STK_ONE`, `STK_TWO`)
2. Messages are sent into **Kafka** running inside Kubernetes (Strimzi)
3. A custom **Go consumer** reads & decodes Protobuf messages
4. Consumer exposes metrics via **/metrics** (Prometheus format)
5. **Prometheus** scrapes these metrics every 10 seconds
6. **Grafana** visualises live price and message-rate graphs

---

# 🧩 Components

## ✅ 1. Kubernetes Cluster (Minikube)

A local Kubernetes cluster created using:

```bash
minikube start
```

All services (Kafka, producers, consumer, Prometheus, Grafana) run inside the cluster.

---

## ✅ 2. Kafka (Strimzi)

Kafka is deployed using the **Strimzi Operator** in the namespace:

```
kafka-challenge
```

Configuration uses **KRaft mode** (no ZooKeeper).
Internal bootstrap server:

```
my-cluster-kafka-bootstrap:9092
```

---

## ✅ 3. Producers (Go → Docker → Kubernetes)

Two producer pods generate synthetic stock prices at 10 messages/sec:

* `STK_ONE`
* `STK_TWO`

Producers use:

* Mean-reverting stochastic price model
* Protobuf encoding (`StockUpdate { timestamp, price }`)
* Go Confluent Kafka client

Example deployment snippet:

```yaml
args:
  - --ticker=STK_ONE
  - --broker=my-cluster-kafka-bootstrap:9092
  - --rate=10
  - --format=protobuf
```

---

## ✅ 4. Consumer (Go + Protobuf)

The consumer:

* Connects to the Kafka bootstrap server
* Subscribes to both stock topics
* Decodes Protobuf messages
* Converts price (cents → float)
* Exports metrics via HTTP `/metrics`

### Custom Prometheus Metrics

* `stock_last_price{ticker="STK_ONE"}`
* `stock_messages_total{ticker="STK_TWO"}`

These metrics power the Grafana dashboards.

Metrics exposed at:

```
http://stock-consumer:8081/metrics
```

---

## ✅ 5. Prometheus (kube-prometheus-stack)

Installed via Helm:

```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm install monitoring-stack prometheus-community/kube-prometheus-stack -n monitoring
```

Prometheus scrapes the consumer using a `ServiceMonitor`, with:

```yaml
endpoints:
  - port: http-metrics
    interval: 10s
```

---

## ✅ 6. Grafana

Grafana is deployed as part of the Prometheus stack.

Port-forwarded for local access:

```bash
kubectl port-forward -n monitoring svc/monitoring-stack-grafana 8082:80
```

Access Grafana:

```
http://localhost:8082
```

Default credentials:

* Username: `admin`
* Password: retrieved from Kubernetes secret

### Dashboards

Panels created:

* **Live stock price** (using `stock_last_price`)
* **Messages per second** (using `rate(stock_messages_total[1m])`)

---

# 🗂 Directory Structure

```
.
├── Dockerfile                # Producer Dockerfile
├── Dockerfile.consumer       # Consumer Dockerfile
├── main.go                   # Producer source
├── consumer/main.go          # Consumer source
├── models/stockfeed/*.pb.go  # Protobuf model
├── producer-one.yaml         # Producer 1 deployment
├── producer-two.yaml         # Producer 2 deployment
├── consumer.yaml             # Consumer deployment + service
├── stock-consumer-servicemonitor.yaml  # Prometheus scraping config
└── README.md
```

---

# 🏗 How to Run Everything

### 1. Start Minikube

```bash
minikube start
```

### 2. Deploy Strimzi Kafka

```bash
kubectl create namespace kafka-challenge
kubectl apply -f strimzi.yaml -n kafka-challenge
kubectl apply -f kafka-cluster.yaml -n kafka-challenge
```

### 3. Build and load images

```bash
docker build -t stock-producer:local .
docker build -t stock-consumer:local -f Dockerfile.consumer .

minikube image load stock-producer:local
minikube image load stock-consumer:local
```

### 4. Deploy producers & consumer

```bash
kubectl apply -f producer-one.yaml -n kafka-challenge
kubectl apply -f producer-two.yaml -n kafka-challenge
kubectl apply -f consumer.yaml -n kafka-challenge
```

### 5. Install Prometheus + Grafana

```bash
kubectl create namespace monitoring
helm install monitoring-stack prometheus-community/kube-prometheus-stack -n monitoring
```

### 6. Add ServiceMonitor

```bash
kubectl apply -f stock-consumer-servicemonitor.yaml
```

### 7. Access Grafana

```bash
kubectl port-forward -n monitoring svc/monitoring-stack-grafana 8082:80
```

Open:

```
http://localhost:8082
```

---

# 📊 Example Queries (Grafana)

### Live last price per ticker

```
stock_last_price
```

### Messages per second

```
rate(stock_messages_total[1m])
```
