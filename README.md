# 🚀 SpringBootPra1 — Kafka Practice Lab

> A hands-on Spring Boot + Apache Kafka project designed to learn, practice, and revise **every core Kafka concept** in real-time — with a live UI dashboard, producer/consumer flow, and interview-ready notes baked right into the code.

---

## 📋 Table of Contents

- [Tech Stack](#-tech-stack)
- [Project Structure](#-project-structure)
- [Architecture & Flow](#-architecture--flow)
- [Prerequisites](#-prerequisites)
- [How to Run](#-how-to-run)
- [API Reference](#-api-reference)
- [UI Dashboard](#-ui-dashboard)
- [Kafka Concepts Covered](#-kafka-concepts-covered-interview-ready)
- [Common Issues & Fixes](#-common-issues--fixes)
- [Ports Quick Reference](#-ports-quick-reference)

---

## 🛠 Tech Stack

| Layer | Technology | Version |
|---|---|---|
| Language | Java | 17 |
| Framework | Spring Boot | 3.4.5 |
| Messaging | Apache Kafka (via Spring Kafka) | Confluent 7.5.0 |
| Web | Spring MVC + SSE (Server-Sent Events) | — |
| Database | H2 (in-memory, for future use) | — |
| Containers | Docker + Docker Compose | — |
| Dashboard | Kafka UI (provectuslabs) | latest |
| Build | Maven Wrapper (`mvnw`) | — |

---

## 📁 Project Structure

```
SpringBootPra1/
│
├── docker-compose.yml                  ← Zookeeper + Kafka + Kafka UI
├── pom.xml                             ← Maven dependencies
│
└── src/main/
    ├── resources/
    │   ├── application.properties      ← Kafka bootstrap, port, serializers
    │   └── static/
    │       └── index.html              ← Live UI Dashboard (served by Spring Boot)
    │
    └── java/com/pavan/springbootpra1/
        ├── SpringBootPra1Application.java
        └── kafka/
            ├── config/
            │   └── KafkaTopicConfig.java    ← Creates "order-topic" (3 partitions)
            ├── producer/
            │   └── OrderProducer.java       ← Publishes messages to Kafka
            ├── consumer/
            │   └── OrderConsumer.java       ← Reads messages + SSE push to UI
            └── controller/
                └── OrderController.java     ← REST API endpoints
```

---

## 🏗 Architecture & Flow

```
  Browser / Postman
       │
       │  POST /api/orders
       ▼
  OrderController
       │
       │  sendOrder(key, value)
       ▼
  OrderProducer  ──────────────────────►  Kafka Broker (port 9092)
  (KafkaTemplate)                               │
                                                │  order-topic
                                                │  ├── Partition 0
                                                │  ├── Partition 1
                                                │  └── Partition 2
                                                │
                                         OrderConsumer  (@KafkaListener)
                                                │
                              ┌─────────────────┼──────────────────┐
                              │                 │                  │
                        In-memory list    SSE Push to          Log to console
                        (history API)    Browser UI            (IntelliJ/terminal)
```

**Key routing rule:** The `orderId` is used as the Kafka **message key** → same orderId always goes to the same partition → guaranteed ordering per order.

---

## ✅ Prerequisites

- **Java 17+** installed (`java -version`)
- **Docker Desktop** running
- **IntelliJ IDEA** (or any IDE)
- No local Kafka installation needed — Docker handles it all

---

## ▶ How to Run

### Step 1 — Start Kafka Stack (Docker)

```bash
# From the project root:
docker-compose up -d
```

This starts **3 containers** in the correct order:
1. `zookeeper` → waits until healthy
2. `kafka` → waits until Zookeeper is healthy, then starts
3. `kafka-ui` → waits until Kafka is healthy, then starts

```bash
# Verify all three are healthy:
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
```

Expected output:
```
kafka-ui    Up X minutes             0.0.0.0:8085->8080/tcp
kafka       Up X minutes (healthy)   0.0.0.0:9092->9092/tcp
zookeeper   Up X minutes (healthy)   0.0.0.0:2181->2181/tcp
```

### Step 2 — Start Spring Boot

**Option A — IntelliJ IDEA:**
- Open `SpringBootPra1Application.java` → click the ▶ Run button

**Option B — Terminal:**
```bash
./mvnw spring-boot:run
```

**Option C — JAR:**
```bash
./mvnw package -DskipTests
java -jar target/SpringBootPra1-0.0.1-SNAPSHOT.jar
```

### Step 3 — Open the Dashboard

| URL | What |
|-----|------|
| `http://localhost:8086` | **Live Order Dashboard** (our custom UI) |
| `http://localhost:8085` | **Kafka UI** (topics, offsets, consumer groups) |

---

## 📡 API Reference

### POST `/api/orders` — Send Single Order

```bash
curl -X POST "http://localhost:8086/api/orders?orderId=ORD-001&item=Laptop&quantity=2"
```

**Response:**
```json
{
  "status": "SUCCESS",
  "message": "Order published to Kafka!",
  "orderId": "ORD-001",
  "topic": "order-topic"
}
```

---

### POST `/api/orders/bulk` — Send Multiple Orders

```bash
curl -X POST "http://localhost:8086/api/orders/bulk?count=10"
```

> 💡 Send bulk orders and watch the dashboard — you'll see messages land on **different partitions** in real time. This is Kafka's parallel processing in action.

---

### GET `/api/orders/history` — All Consumed Orders

```bash
curl http://localhost:8086/api/orders/history
```

Returns the last 100 orders consumed by the listener (persisted in memory).

---

### GET `/api/orders/stream` — Live SSE Stream

```
http://localhost:8086/api/orders/stream
```

Server-Sent Events endpoint. The UI subscribes to this automatically. Every time Kafka delivers a message to `OrderConsumer`, it is instantly pushed to all connected browser tabs — **no polling**.

---

## 🖥 UI Dashboard

Open **`http://localhost:8086`** in your browser.

```
┌─────────────────────────────────────────────────────────────────────┐
│  🚀 Kafka Order Dashboard               [Kafka Connected ●]  Kafka UI│
├──────────────────────────┬──────────────────────────────────────────┤
│                          │  Total: 15   Part 0: 5   Part 1: 6  P2:4 │
│  📦 Send Single Order    │                                          │
│  ┌──────────────────┐    │  🔴 Live Order Stream                    │
│  │ Order ID: ORD-001│    │  ┌────────────────────────────────────┐  │
│  │ Item:     Laptop │    │  │ ⏰ 10:44:01  [Partition 1] Offset 7│  │
│  │ Qty:      2      │    │  │ 🔑 ORD-001                         │  │
│  └──────────────────┘    │  │ 📄 {"orderId":"ORD-001",...}       │  │
│  [⚡ Publish] [🎲 Random]│  │                                    │  │
│                          │  │ ⏰ 10:44:00  [Partition 0] Offset 6│  │
│  📬 Send Bulk Orders     │  │ ...                                │  │
│  [Send 5] [Send 10]      │  └────────────────────────────────────┘  │
│                          │                                          │
│  📚 Interview Cheat-Sheet│                                          │
└──────────────────────────┴──────────────────────────────────────────┘
```

**Features:**
- ⚡ Send a single order with custom ID / item / quantity
- 🎲 Random order generator button
- 📬 Bulk send (5, 10, or custom count)
- 🔴 Real-time live stream via **SSE** (Server-Sent Events — no polling!)
- 📊 Partition counters — see how Kafka distributes messages across Partition 0/1/2
- 📖 Built-in Kafka interview cheat-sheet
- 🔗 Direct links to Kafka UI topics & consumer groups

---

## 📚 Kafka Concepts Covered (Interview-Ready)

| Concept | Where in Code | Interview Answer |
|---|---|---|
| **Topic** | `KafkaTopicConfig.java` | Named stream of records; split into partitions for scalability |
| **Partition** | `KafkaTopicConfig.java` (3 partitions) | Sub-log enabling parallelism; same key → same partition |
| **Producer** | `OrderProducer.java` | Publishes messages; uses `KafkaTemplate`; async with `CompletableFuture` |
| **Consumer** | `OrderConsumer.java` | Reads via `@KafkaListener`; runs in background thread |
| **Consumer Group** | `application.properties` (`order-group`) | Set of consumers sharing a topic's partitions; each partition → exactly 1 consumer in the group |
| **Offset** | Logged in `OrderConsumer.java` | Sequential ID per message within a partition; tracks consumer position |
| **Key-based routing** | `OrderProducer.sendOrder(orderId, ...)` | Same key → same partition → ordered delivery for that key |
| **auto-offset-reset=earliest** | `application.properties` | New consumer group reads from the very beginning |
| **Replication factor** | `KafkaTopicConfig.java` (replicas=1) | Copies of each partition for fault tolerance (use 3 in production) |
| **Async send** | `OrderProducer.java` (`CompletableFuture`) | Kafka send is async by default; callback via `whenComplete` |
| **Zookeeper** | `docker-compose.yml` | Manages broker metadata & leader election (KRaft replaces it in Kafka 3.x+) |

---

## ⚠ Common Issues & Fixes

### ❌ `KeeperErrorCode = NodeExists` — Kafka crashes on startup

**Why:** Kafka previously stopped ungracefully → left a stale ephemeral broker registration node in Zookeeper.

**Fix:**
```bash
# Always use -v to wipe stale Zookeeper state
docker-compose down -v
docker-compose up -d
```

> 🔑 **Rule:** Always use `docker-compose down -v` (not just `down`) when stopping, to prevent this issue on next startup.

---

### ❌ `Web server failed to start. Port XXXX was already in use`

**Fix — find and kill the process:**
```powershell
# Find the PID using the port
netstat -ano | Select-String ":8086 " | Select-String "LISTENING"

# Kill it (replace 12345 with actual PID)
taskkill /PID 12345 /F
```

**Or change the port in `application.properties`:**
```properties
server.port=8087
```

---

### ❌ Kafka UI shows "1 cluster Offline"

**Why:** Kafka container is not running or not yet healthy.

**Fix:**
```bash
docker ps -a | grep kafka          # check status
docker logs kafka --tail 30        # check error logs
docker-compose down -v             # clean restart
docker-compose up -d
```

---

### ❌ `Connection to node -1 (localhost/127.0.0.1:9092) could not be established`

**Why:** Spring Boot started before Kafka was fully up, or Kafka container exited.

**Fix:** Wait ~30 seconds after `docker-compose up -d` for Kafka to fully start, then restart Spring Boot. The healthchecks in `docker-compose.yml` ensure correct startup order.

---

## 🗂 Ports Quick Reference

| Port | Service | URL |
|------|---------|-----|
| `8086` | Spring Boot App | `http://localhost:8086` |
| `8085` | Kafka UI Dashboard | `http://localhost:8085` |
| `9092` | Kafka Broker (host access) | `localhost:9092` |
| `29092` | Kafka Broker (Docker internal) | `kafka:29092` |
| `2181` | Zookeeper | `localhost:2181` |

---

## 🔄 Kafka Listener Dual-Network Explained

```
EXTERNAL://localhost:9092   ← Spring Boot (running on host machine) connects here
INTERNAL://kafka:29092      ← Kafka UI (running in Docker) connects here
```

This is why the `docker-compose.yml` declares **two listeners** — one for host-to-container traffic, one for container-to-container traffic.

---

## 🗺 What's Next (Extend This Lab)

| Topic | How to Practice |
|---|---|
| JSON serialization | Replace `String` producer/consumer with `Order` POJO + Jackson |
| Error handling / DLT | Add `@KafkaListener` Dead Letter Topic config |
| Multiple consumer groups | Add a second `@KafkaListener` with a different `groupId` |
| Manual offset commit | Set `enable.auto.commit=false` and call `ack.acknowledge()` |
| Kafka Streams | Add `spring-kafka-streams` dependency, build a word-count stream |
| Schema Registry | Use Confluent Avro schema registry for typed messages |
| Multiple topics | Create `payment-topic`, `notification-topic`, chain them |
| KRaft mode (no Zookeeper) | Replace ZK image with Kafka KRaft single-node setup |

---

> 💡 **Interview Tip:** Every Java file in `src/main/java/com/pavan/springbootpra1/kafka/` contains detailed Javadoc comments explaining the Kafka concept it demonstrates, with common interview Q&As. Read through them as a study guide!

