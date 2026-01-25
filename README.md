# AstroPay Double-Entry Ledger POC

Proof of Concept de un sistema de ledger contable con doble entrada, implementando patrones de arquitectura empresarial y observabilidad completa.

## 🏗️ Arquitectura

- **Clean Architecture**: Separación en capas (Domain, Application, Infrastructure, API)
- **Double-Entry Accounting**: Sistema contable con débitos y créditos balanceados
- **ACID Compliance**: Transacciones atómicas con PostgreSQL
- **Pessimistic Locking**: `SELECT ... FOR UPDATE` para prevenir race conditions
- **Transactional Outbox Pattern**: Garantiza atomicidad entre DB y eventos
- **Idempotency**: Redis para prevenir procesamiento duplicado
- **Event-Driven**: Kafka para publicación de eventos de dominio

## 🚀 Stack Tecnológico

### Backend
- **Java 21** con Spring Boot 3.2
- **PostgreSQL 16** - Base de datos transaccional
- **Redis 7** - Cache e idempotencia
- **Kafka** - Event streaming

### Observabilidad
- **OpenTelemetry Collector** - Pipeline unificado de telemetría
- **Jaeger** - Distributed tracing
- **Prometheus** - Métricas
- **Grafana** - Visualización y dashboards
- **Loki** - Agregación de logs

### Herramientas de Desarrollo
- **Kafka UI** - Interfaz web para Kafka
- **Redis Commander** - Interfaz web para Redis
- **DataGrip/pgAdmin** - Gestión de PostgreSQL

## 📦 Estructura del Proyecto

```
ledger-poc/
├── src/main/java/com/astropay/ledger/
│   ├── domain/              # Entidades y lógica de negocio
│   ├── application/         # Casos de uso y DTOs
│   ├── infrastructure/      # Implementaciones (JDBC, Redis, Kafka)
│   ├── api/                 # Controllers y exception handlers
│   └── config/              # Configuración de Spring
├── docker/                  # Configuraciones de infraestructura
│   ├── init-db.sql         # Schema de base de datos
│   ├── otel-collector-config.yml
│   ├── prometheus.yml
│   ├── loki-config.yml
│   └── grafana/
│       ├── provisioning/   # Datasources y dashboards
│       └── dashboards/     # Dashboards exportados
├── postman/                # Colección de Postman para testing
└── docker-compose.yml      # Orquestación de servicios
```

## 🎯 Características Principales

### 1. Transferencias con Doble Entrada
- Cada transferencia genera dos entradas: débito y crédito
- Balance automático y validación de saldos
- Transacciones ACID completas

### 2. Idempotencia
- Keys de idempotencia almacenadas en Redis (TTL 24h)
- Previene procesamiento duplicado de requests
- Retorna resultado cacheado para requests repetidos

### 3. Transactional Outbox
- Eventos guardados en tabla `outbox_events` en la misma transacción
- Processor asíncrono publica a Kafka cada 5 segundos
- Reintentos automáticos (máx 3) con tracking de errores

### 4. Observabilidad Completa
- **Traces**: Seguimiento end-to-end de requests
- **Metrics**: Rate, latency, errors, DB pool, JVM
- **Logs**: Agregados y correlacionados con traces

## 🚀 Quick Start

### Prerrequisitos
- Docker & Docker Compose
- Java 21
- Maven 3.9+

### 1. Levantar Infraestructura

```bash
cd ledger-poc
docker-compose up -d
```

Servicios disponibles:
- PostgreSQL: `localhost:5432`
- Redis: `localhost:6379`
- Kafka: `localhost:9092`
- Jaeger UI: http://localhost:16686
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (admin/admin)
- Kafka UI: http://localhost:8090
- Redis Commander: http://localhost:8081

### 2. Compilar y Ejecutar Aplicación

```bash
mvn clean install
mvn spring-boot:run
```

La aplicación estará disponible en: http://localhost:8080

### 3. Probar API

Importar la colección de Postman desde `postman/Ledger-Service.postman_collection.json`

**Ejemplo de transferencia:**

```bash
POST http://localhost:8080/api/transfers
Content-Type: application/json

{
  "idempotencyKey": "transfer-001",
  "sourceAccountId": "a1111111-1111-1111-1111-111111111111",
  "destinationAccountId": "a2222222-2222-2222-2222-222222222222",
  "amount": "100.00",
  "currency": "USD"
}
```

## 📊 Dashboards y Monitoreo

### Grafana Dashboards
1. **Transfer Request Rate**: QPS del endpoint de transfers
2. **Success vs Error Rate**: Comparación de requests exitosos vs errores
3. **Transfer Latency**: P50, P95, P99 percentiles
4. **DB Connection Pool**: Uso de conexiones HikariCP

### Queries Útiles

**Ver eventos en Kafka:**
```bash
docker exec ledger-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic ledger-events \
  --from-beginning
```

**Ver datos en Redis:**
```bash
docker exec ledger-redis redis-cli KEYS "idempotency:*"
```

**Ver eventos en outbox:**
```sql
SELECT id, event_type, status, created_at, processed_at 
FROM outbox_events 
ORDER BY created_at DESC 
LIMIT 10;
```

## 🗄️ Modelo de Datos

### Tablas Principales

- **accounts**: Cuentas de usuario
- **account_balances**: Balances actuales con constraint de saldo positivo
- **transactions**: Registro de transferencias
- **ledger_entries**: Entradas de doble contabilidad (débito/crédito)
- **outbox_events**: Cola de eventos para publicación a Kafka

### Cuentas de Prueba

```
Account 1: a1111111-1111-1111-1111-111111111111 (Balance: $1000)
Account 2: a2222222-2222-2222-2222-222222222222 (Balance: $500)
```

## 🔒 Concurrencia y Consistencia

- **Pessimistic Locking**: `SELECT ... FOR UPDATE` en cuentas
- **Transaction Isolation**: READ COMMITTED
- **Constraint Checks**: Balance no negativo a nivel de DB
- **Idempotency**: Previene double-spending

## 📈 Métricas Clave (PromQL)

```promql
# Request rate
rate(http_server_requests_seconds_count{uri="/api/transfers"}[5m])

# Latency P95
histogram_quantile(0.95, rate(http_server_requests_seconds_bucket[5m]))

# DB connections
hikaricp_connections_active{pool="HikariPool-1"}
```

## 🧪 Testing

```bash
# Unit tests
mvn test

# Integration tests
mvn verify
```

## 📝 Notas de Implementación

- Sin optimistic locking (solo pessimistic)
- Outbox processor corre cada 5 segundos
- Idempotency TTL: 24 horas
- Max reintentos outbox: 3
- Kafka topic: `ledger-events`

## 🤝 Contribución

Este es un POC para demostración de patrones arquitectónicos.

## 📄 Licencia

Proyecto interno de AstroPay.
