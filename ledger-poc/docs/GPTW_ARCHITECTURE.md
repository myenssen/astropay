# GPTW Hub: Event-Driven Survey Data Integration Architecture

## System Overview

This document describes the distributed, event-driven architecture I implemented at Great Place to Work (GPTW) for processing and distributing survey results across multiple consumer systems.

---

## Architecture Diagram

```mermaid
flowchart LR
    subgraph Sources["Data Sources"]
        ATL[ATL SaaS]
        HCM[HCM System]
        Batch[CU Batch]
        Omni[Omni Data<br/>Lake & CDDS]
    end
    
    subgraph Integration["Integration Layer (GCP)"]
        Ingestion[wpc-ingestion-service]
        IntegrationSvc[wpc-integration-service]
    end
    
    subgraph Processing["Processing & Analytics"]
        DW[Omni DW]
        Analytics[Analytics Engine]
        ML[Kubeflow ML<br/>Pipeline]
    end
    
    subgraph EventBus["Event Bus"]
        PubSub[Cloud Pub/Sub<br/>Kafka Topics]
    end
    
    subgraph AsyncPersistence["Async Data Layer"]
        Sync[delib-data-sync-service]
        Mongo[(MongoDB)]
        Cache[Redis Cache]
    end
    
    subgraph Consumers["Consumer Services"]
        Identity[Identity Service]
        TMS[TMS]
        Gateway[AI Gateway]
        Looker[deib-looker-service]
        Proxy[External Services<br/>Proxy]
    end
    
    subgraph UI["User Interface"]
        Dashboard[GPTW Hub<br/>Dashboard & Charts]
    end
    
    Sources --> Integration
    Integration --> Processing
    Processing --> PubSub
    PubSub --> AsyncPersistence
    AsyncPersistence --> Mongo
    Mongo --> Consumers
    Consumers --> UI
    
    style Sources fill:#e3f2fd
    style Integration fill:#fff4e1
    style Processing fill:#f3e5f5
    style PubSub fill:#e8f5e9
    style AsyncPersistence fill:#fff3e0
    style Consumers fill:#fce4ec
    style UI fill:#e0f2f1
```

---

## Key Components & Responsibilities

### **1. Integration Services (Producer)**

**wpc-integration-service**:
- Receives survey results from multiple sources (ATL SaaS, HCM, Omni Data Lake)
- Validates and normalizes incoming data
- Publishes events to Cloud Pub/Sub topics
- Handles data ingestion at scale

**Pattern**: Similar to Ledger Service publishing transfer events

### **2. Cloud Pub/Sub (Event Bus)**

**Responsibilities**:
- Decouples data producers from consumers
- Guarantees at-least-once delivery
- Maintains event ordering per survey/organization
- Enables multiple independent consumers

**Topics**:
- `survey.results.completed`
- `survey.analytics.calculated`
- `survey.ml.insights`

**Pattern**: Identical to Kafka in Ledger System

### **3. Async Data Sync Service (Consumer)**

**delib-data-sync-service**:
- Subscribes to Pub/Sub topics
- Processes events asynchronously
- Populates MongoDB with survey data
- Handles data cleanup and caching
- Triggers downstream Dataflow jobs

**Pattern**: Similar to EventPublisher polling outbox

### **4. MongoDB (Async Persistence)**

**Purpose**:
- Stores processed survey results
- Optimized for read-heavy workloads (dashboards, charts)
- Denormalized data for fast queries
- Separate from transactional data store

**Pattern**: Similar to how account_balances is optimized for reads

### **5. Consumer Services**

Multiple services consume data independently:
- **Identity**: User management and authentication
- **TMS**: Talent Management System
- **AI Gateway**: ML-powered insights
- **deib-looker-service**: Data visualization and reporting
- **External Services Proxy**: Third-party integrations

**Pattern**: Like Notifications, Fraud Detection, Rewards in Ledger System

---

## Event-Driven Flow

### **Survey Processing Sequence**

```mermaid
sequenceDiagram
    participant Source as Survey Source
    participant Integration as Integration Service
    participant PubSub as Cloud Pub/Sub
    participant Sync as Data Sync Service
    participant Mongo as MongoDB
    participant Consumer as Consumer Services
    participant UI as Dashboard
    
    Source->>Integration: POST /survey/results
    Integration->>Integration: Validate & Transform
    Integration->>PubSub: Publish survey.completed event
    Integration-->>Source: 202 Accepted
    
    Note over PubSub,Sync: Async Processing
    
    PubSub->>Sync: Deliver event
    Sync->>Sync: Process & Clean data
    Sync->>Mongo: Insert survey results
    
    Consumer->>Mongo: Query survey data
    Consumer->>UI: Render charts & insights
```

---

## Key Design Patterns

### **1. Event-Driven Architecture**

**Implementation**:
- Integration Service publishes events (producer)
- Cloud Pub/Sub as message broker
- Multiple consumers subscribe independently
- Async processing decouples systems

**Benefits**:
- Scalability: Add consumers without changing producer
- Resilience: Consumer failures don't affect ingestion
- Flexibility: Each consumer processes at its own pace

### **2. Async Data Population**

**Challenge**: Survey results need to be available for multiple systems with different read patterns.

**Solution**:
- Publish event immediately (fast response)
- Populate MongoDB asynchronously
- Consumers read from optimized data store

**Trade-off**: Eventual consistency (acceptable for analytics)

### **3. Multiple Independent Consumers**

Each service has its own consumer group:
```
survey.results.completed topic
├─ delib-data-sync-service (group: sync)
├─ identity-service (group: identity)
├─ tms-service (group: tms)
└─ looker-service (group: analytics)
```

All receive the same events independently.

### **4. Separation of Concerns**

- **Integration Service**: Only handles ingestion & publishing
- **Pub/Sub**: Only handles message delivery
- **Sync Service**: Only handles MongoDB population
- **Consumer Services**: Only handle business logic

---

## Scalability & Performance

### **Handling High Volume**

**Survey ingestion**: ~500 surveys/second at peak

**Strategies**:
- Horizontal scaling of integration-service (10-15 pods)
- Pub/Sub partitioning by organization_id
- MongoDB sharding by survey date
- Redis caching for frequently accessed data

### **Monitoring & Observability**

**Metrics tracked**:
- Event publishing rate
- Consumer lag (time between publish and process)
- MongoDB write throughput
- End-to-end latency (source → dashboard)

**Distributed tracing**:
- Trace ID propagated through entire flow
- OpenTelemetry for cross-service visibility

---

## Comparison: GPTW vs AstroPay Ledger

| Aspect | GPTW Survey System | AstroPay Ledger |
|--------|-------------------|-----------------|
| **Producer** | Integration Service | Ledger Service |
| **Event Bus** | Cloud Pub/Sub | Kafka |
| **Event Type** | Survey results | Transfer events |
| **Async Store** | MongoDB | (Event outbox pattern) |
| **Consumers** | Identity, TMS, Looker | Notifications, Fraud, Rewards |
| **Consistency** | Eventual (acceptable) | Strong (required) |
| **Pattern** | Event-Driven | Event-Driven + Transactional Outbox |

---

## Key Takeaways

**Experience with distributed systems**:
- ✅ Event-driven architecture with Pub/Sub/Kafka
- ✅ Async processing and eventual consistency
- ✅ Multiple independent consumers
- ✅ Horizontal scaling of stateless services
- ✅ Monitoring and observability in production

**Transferable skills to Ledger System**:
- Understanding of event-driven patterns
- Experience with message brokers (Pub/Sub ≈ Kafka)
- Async data population strategies
- Multi-consumer architecture
- Production operations at scale

---

## Real-World Challenges Solved

### **1. Consumer Lag**

**Problem**: Sync service couldn't keep up during peak hours (500 surveys/sec)

**Solution**:
- Increased consumer instances (5 → 15)
- Batch processing (100 events at once)
- Optimized MongoDB writes (bulk inserts)

### **2. Event Ordering**

**Problem**: Survey updates arriving out of order

**Solution**:
- Partition key = organization_id
- Ensures all events for same org go to same partition
- Maintains ordering per organization

### **3. Failed Event Processing**

**Problem**: Some events failed to process (data validation errors)

**Solution**:
- Dead Letter Queue for failed events
- Retry with exponential backoff
- Manual review queue for persistent failures

---

This architecture demonstrates hands-on experience with the same distributed systems patterns used in the AstroPay Ledger design.
