# AstroPay Ledger Service - POC

Proof of Concept de un sistema de ledger con double-entry accounting, implementando SOLID principles y clean architecture.

## 🏗️ Arquitectura

```
ledger-poc/
├── src/main/java/com/astropay/ledger/
│   ├── domain/                          # Domain Layer (Core Business Logic)
│   │   ├── model/                       # Entities & Value Objects
│   │   │   ├── Account.java
│   │   │   ├── Transaction.java
│   │   │   ├── LedgerEntry.java
│   │   │   └── ...
│   │   ├── repository/                  # Repository Interfaces (DIP)
│   │   │   ├── AccountRepository.java
│   │   │   ├── TransactionRepository.java
│   │   │   └── LedgerEntryRepository.java
│   │   └── service/                     # Domain Services
│   │       ├── IdempotencyService.java
│   │       └── EventPublisher.java
│   ├── application/                     # Application Layer
│   │   ├── service/
│   │   │   └── TransferService.java     # Use Case Orchestration
│   │   └── dto/
│   │       ├── TransferRequest.java
│   │       └── TransferResult.java
│   ├── infrastructure/                  # Infrastructure Layer
│   │   ├── persistence/                 # Repository Implementations
│   │   │   ├── JdbcAccountRepository.java
│   │   │   ├── JdbcTransactionRepository.java
│   │   │   └── JdbcLedgerEntryRepository.java
│   │   ├── cache/
│   │   │   └── RedisIdempotencyService.java
│   │   └── messaging/
│   │       └── KafkaEventPublisher.java
│   └── api/                             # API Layer (Controllers)
│       └── TransferController.java
├── docker/                              # Docker Configuration
│   ├── init-db.sql                      # Database Schema
│   ├── prometheus.yml
│   ├── loki-config.yml
│   ├── promtail-config.yml
│   └── grafana/
│       ├── provisioning/
│       └── dashboards/
├── docker-compose.yml                   # Full Infrastructure Stack
├── pom.xml
└── README.md

```

## 🎯 SOLID Principles Aplicados

### Single Responsibility Principle (SRP)
- `TransferService`: Solo orquesta transferencias
- `IdempotencyService`: Solo maneja idempotencia
- `EventPublisher`: Solo publica eventos
- Cada repositorio maneja una sola entidad

### Open/Closed Principle (OCP)
- Interfaces de repositorio permiten extensión sin modificación
- Nuevos tipos de transacciones pueden agregarse sin cambiar código existente

### Liskov Substitution Principle (LSP)
- Todas las implementaciones de repositorios son intercambiables
- Mocks pueden reemplazar implementaciones reales en tests

### Interface Segregation Principle (ISP)
- Interfaces pequeñas y enfocadas (`IdempotencyService`, `EventPublisher`)
- Clientes solo dependen de métodos que usan

### Dependency Inversion Principle (DIP)
- Capa de dominio define interfaces
- Capa de infraestructura implementa interfaces
- Inyección de dependencias vía Spring

## 🚀 Stack Tecnológico

### Aplicación
- **Java 17**
- **Spring Boot 3.2.1**
- **PostgreSQL 16** - Base de datos transaccional
- **Redis 7** - Cache e idempotencia
- **Kafka 7.5** - Event streaming

### Observabilidad
- **OpenTelemetry** - Instrumentación
- **Jaeger** - Distributed tracing
- **Prometheus** - Métricas
- **Grafana** - Visualización
- **Loki** - Log aggregation
- **Promtail** - Log shipping

## 📋 Prerequisitos

- Docker & Docker Compose
- Java 17 JDK
- Maven 3.8+
- Postman (opcional, para testing)

## 🏃 Quick Start

### 1. Levantar Infraestructura

```bash
# Clonar/navegar al proyecto
cd ledger-poc

# Levantar todos los servicios
docker-compose up -d

# Verificar que todos los servicios estén healthy
docker-compose ps
```

**Servicios disponibles:**
- PostgreSQL: `localhost:5432`
- Redis: `localhost:6379`
- Kafka: `localhost:9092`
- Jaeger UI: `http://localhost:16686`
- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000` (admin/admin)
- Loki: `localhost:3100`

### 2. Compilar Aplicación

```bash
# Compilar con Maven
mvn clean package -DskipTests

# O con Maven Wrapper
./mvnw clean package -DskipTests
```

### 3. Ejecutar Aplicación

```bash
# Opción 1: Con Maven
mvn spring-boot:run

# Opción 2: Con JAR
java -jar target/ledger-service-1.0.0.jar

# Opción 3: Con OpenTelemetry Java Agent (recomendado)
java -javaagent:opentelemetry-javaagent.jar \
     -Dotel.service.name=ledger-service \
     -Dotel.traces.exporter=otlp \
     -Dotel.exporter.otlp.endpoint=http://localhost:4317 \
     -jar target/ledger-service-1.0.0.jar
```

La aplicación estará disponible en `http://localhost:8080`

### 4. Crear Cuentas de Prueba

```bash
# Cuenta 1 (Alice)
curl -X POST http://localhost:8080/api/accounts \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "123e4567-e89b-12d3-a456-426614174000",
    "currency": "USD",
    "initialBalance": 1000.00
  }'

# Cuenta 2 (Bob)
curl -X POST http://localhost:8080/api/accounts \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "987fcdeb-51a2-43f7-8d9e-1234567890ab",
    "currency": "USD",
    "initialBalance": 500.00
  }'
```

### 5. Realizar Transferencia

```bash
curl -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -d '{
    "idempotencyKey": "transfer-001",
    "sourceUserId": "123e4567-e89b-12d3-a456-426614174000",
    "destinationUserId": "987fcdeb-51a2-43f7-8d9e-1234567890ab",
    "amount": 100.00,
    "currency": "USD"
  }'
```

**Respuesta esperada:**
```json
{
  "transactionId": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
  "status": "COMPLETED",
  "message": "Transfer completed successfully"
}
```

### 6. Verificar Idempotencia

```bash
# Reintentar la misma transferencia (mismo idempotencyKey)
curl -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -d '{
    "idempotencyKey": "transfer-001",
    "sourceUserId": "123e4567-e89b-12d3-a456-426614174000",
    "destinationUserId": "987fcdeb-51a2-43f7-8d9e-1234567890ab",
    "amount": 100.00,
    "currency": "USD"
  }'
```

**Respuesta:**
```json
{
  "transactionId": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
  "status": "COMPLETED",
  "message": "Transfer already processed (idempotency)"
}
```

## 📊 Observabilidad

### Jaeger - Distributed Tracing

1. Abrir `http://localhost:16686`
2. Seleccionar servicio: `ledger-service`
3. Buscar trazas de operaciones `/api/transfers`
4. Ver el flujo completo:
   - HTTP Request
   - Redis idempotency check
   - PostgreSQL queries (SELECT FOR UPDATE, INSERTs, UPDATEs)
   - Kafka event publishing

### Grafana - Dashboards

1. Abrir `http://localhost:3000` (admin/admin)
2. Dashboards pre-configurados:
   - **Ledger Service Overview**: Métricas generales
   - **Transfer Operations**: Latencia, throughput, errores
   - **Database Performance**: Query times, connection pool
   - **Kafka Events**: Publishing rate, lag

### Prometheus - Métricas

1. Abrir `http://localhost:9090`
2. Queries útiles:
```promql
# Request rate
rate(http_server_requests_seconds_count{uri="/api/transfers"}[1m])

# P95 latency
histogram_quantile(0.95, rate(http_server_requests_seconds_bucket[5m]))

# Error rate
rate(http_server_requests_seconds_count{status=~"5.."}[1m])

# Idempotency cache hits
rate(redis_commands_total{command="get",result="hit"}[1m])
```

### Loki - Logs

1. En Grafana, ir a "Explore"
2. Seleccionar datasource: "Loki"
3. Query logs:
```logql
{job="ledger-service"} |= "transfer"
{job="ledger-service"} |= "ERROR"
{job="ledger-service"} | json | transactionId="7c9e6679-7425-40de-944b-e07fc1f90ae7"
```

## 🧪 Testing con Postman

Importar la collection: `postman/Ledger-Service.postman_collection.json`

**Requests incluidos:**
1. Create Account (Alice)
2. Create Account (Bob)
3. Transfer Money
4. Transfer Money (Idempotency Test)
5. Get Account Balance
6. Get Transaction Details
7. Get Ledger Entries

## 🗄️ Database Schema

```sql
-- Accounts
CREATE TABLE accounts (
    account_id UUID PRIMARY KEY,
    user_id UUID NOT NULL UNIQUE,
    currency VARCHAR(3) NOT NULL DEFAULT 'USD',
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Account Balances (optimized for reads)
CREATE TABLE account_balances (
    account_id UUID PRIMARY KEY REFERENCES accounts(account_id),
    balance DECIMAL(19, 4) NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    CONSTRAINT positive_balance CHECK (balance >= 0)
);

-- Transactions
CREATE TABLE transactions (
    transaction_id UUID PRIMARY KEY,
    idempotency_key VARCHAR(255) UNIQUE NOT NULL,
    source_account_id UUID NOT NULL REFERENCES accounts(account_id),
    destination_account_id UUID NOT NULL REFERENCES accounts(account_id),
    amount DECIMAL(19, 4) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    status VARCHAR(20) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Ledger Entries (immutable)
CREATE TABLE ledger_entries (
    entry_id BIGSERIAL PRIMARY KEY,
    transaction_id UUID NOT NULL,
    account_id UUID NOT NULL REFERENCES accounts(account_id),
    entry_type VARCHAR(10) NOT NULL,
    amount DECIMAL(19, 4) NOT NULL,
    balance_after DECIMAL(19, 4) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    INDEX idx_transaction_id (transaction_id),
    INDEX idx_account_id (account_id)
);
```

## 🔍 Verificación de ACID

### Atomicity
```bash
# Transferencia con balance insuficiente
curl -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -d '{
    "idempotencyKey": "transfer-fail-001",
    "sourceUserId": "123e4567-e89b-12d3-a456-426614174000",
    "destinationUserId": "987fcdeb-51a2-43f7-8d9e-1234567890ab",
    "amount": 999999.00,
    "currency": "USD"
  }'

# Verificar que NO se crearon entries parciales
psql -U ledger_user -d ledger_db -c \
  "SELECT * FROM ledger_entries WHERE transaction_id = 
   (SELECT transaction_id FROM transactions WHERE idempotency_key = 'transfer-fail-001')"
```

### Consistency
```bash
# Verificar que debits = credits
psql -U ledger_user -d ledger_db -c \
  "SELECT 
    SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE 0 END) as total_debits,
    SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE 0 END) as total_credits
   FROM ledger_entries"
```

### Isolation
```bash
# Ejecutar 10 transferencias concurrentes
for i in {1..10}; do
  curl -X POST http://localhost:8080/api/transfers \
    -H "Content-Type: application/json" \
    -d "{
      \"idempotencyKey\": \"concurrent-$i\",
      \"sourceUserId\": \"123e4567-e89b-12d3-a456-426614174000\",
      \"destinationUserId\": \"987fcdeb-51a2-43f7-8d9e-1234567890ab\",
      \"amount\": 10.00,
      \"currency\": \"USD\"
    }" &
done
wait

# Verificar que el balance final es correcto
# Initial: 1000 - (10 * 10) = 900
```

### Durability
```bash
# Realizar transferencia
curl -X POST http://localhost:8080/api/transfers ...

# Matar el servicio
docker-compose kill ledger-service

# Reiniciar
docker-compose up -d ledger-service

# Verificar que la transacción persiste
curl http://localhost:8080/api/transactions/{transactionId}
```

## 🐛 Troubleshooting

### Servicios no levantan
```bash
# Ver logs
docker-compose logs -f [service-name]

# Reiniciar servicios
docker-compose restart

# Limpiar y reiniciar
docker-compose down -v
docker-compose up -d
```

### Aplicación no conecta a PostgreSQL
```bash
# Verificar que PostgreSQL está healthy
docker-compose ps postgres

# Ver logs de PostgreSQL
docker-compose logs postgres

# Verificar conectividad
docker exec -it ledger-postgres psql -U ledger_user -d ledger_db -c "SELECT 1"
```

### Redis no responde
```bash
# Verificar Redis
docker exec -it ledger-redis redis-cli ping

# Ver keys de idempotencia
docker exec -it ledger-redis redis-cli KEYS "transfer:*"
```

### Kafka no recibe eventos
```bash
# Ver topics
docker exec -it ledger-kafka kafka-topics --list --bootstrap-server localhost:9092

# Consumir eventos
docker exec -it ledger-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic ledger.events \
  --from-beginning
```

## 📚 Recursos Adicionales

- [Spring Boot Documentation](https://docs.spring.io/spring-boot/docs/current/reference/html/)
- [OpenTelemetry Java](https://opentelemetry.io/docs/instrumentation/java/)
- [Jaeger Documentation](https://www.jaegertracing.io/docs/)
- [Grafana Documentation](https://grafana.com/docs/)

## 🤝 Contribuir

Este es un POC para demostración. Para mejoras:
1. Fork el proyecto
2. Crear feature branch
3. Commit cambios
4. Push y crear Pull Request

## 📝 Notas para la Entrevista

**Puntos clave a mencionar:**

1. **SOLID Principles**: Cada clase tiene una responsabilidad única, interfaces segregadas, dependency inversion
2. **Clean Architecture**: Separación clara entre domain, application, infrastructure, y API layers
3. **ACID Compliance**: Transacciones atómicas, SELECT FOR UPDATE, optimistic locking
4. **Idempotency**: Redis cache + database fallback
5. **Observability**: Full stack con tracing, metrics, y logs
6. **Event-Driven**: Kafka para desacoplamiento
7. **Production-Ready**: Health checks, graceful shutdown, structured logging

**Posibles preguntas:**

- **"¿Por qué PostgreSQL y no NoSQL?"** → ACID guarantees, strong consistency
- **"¿Cómo manejas deadlocks?"** → Lock ordering (pendiente implementar)
- **"¿Qué pasa si Redis cae?"** → Fallback a PostgreSQL para idempotencia
- **"¿Cómo escalas esto?"** → Horizontal scaling (stateless), read replicas, partitioning
- **"¿Exactly-once o at-least-once?"** → At-least-once + idempotent consumers

## 📄 Licencia

MIT License - Uso libre para demostración y aprendizaje.
