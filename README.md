# Distributed Job Scheduling System

A production-ready, distributed task queue system built with Spring Boot, Apache Kafka, PostgreSQL, Redis, and React. Supports priority-based job routing, exponential backoff retries, dead-letter queues, and a real-time management dashboard.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Services](#services)
  - [Core Module](#core-module)
  - [Scheduler Service](#scheduler-service)
  - [Worker Service](#worker-service)
  - [Dashboard](#dashboard)
- [Job Lifecycle](#job-lifecycle)
- [Kafka Topology](#kafka-topology)
- [Database Schema](#database-schema)
- [REST API](#rest-api)
- [Configuration](#configuration)
- [Getting Started](#getting-started)
- [Testing](#testing)
- [Key Design Decisions](#key-design-decisions)
- [Operational Features](#operational-features)

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Client / Dashboard                           │
│                    React + TypeScript (port 5173)                   │
└───────────────────────────┬─────────────────────────────────────────┘
                            │ REST (X-API-Key)
                            ▼
┌─────────────────────────────────────────────────────────────────────┐
│                      Scheduler Service                              │
│                   Spring Boot 3.3 (port 8080)                       │
│  ┌──────────────┐  ┌──────────────┐  ┌─────────────────────────┐   │
│  │ JobController│  │  JobService  │  │   JobProducerService    │   │
│  │  (REST API)  │  │ (read + cache│  │ (DB write + Kafka pub)  │   │
│  └──────────────┘  └──────┬───────┘  └────────────┬────────────┘   │
└─────────────────────────────────────────────────────────────────────┘
         │ read/write                        │ publish
         ▼                                   ▼
┌─────────────────┐          ┌──────────────────────────────────────┐
│   PostgreSQL 16  │          │              Apache Kafka            │
│  (jobs table)   │          │  task.high  task.medium  task.low    │
└────────┬────────┘          │               task.dlq               │
         │                   └────────────────┬─────────────────────┘
         │ read/write                         │ consume
         ▼                                   ▼
┌─────────────────────────────────────────────────────────────────────┐
│                        Worker Service                               │
│                   Spring Boot 3.3 (port 8081)                       │
│  ┌─────────────┐  ┌──────────────────┐  ┌──────────────────────┐   │
│  │ JobConsumer │  │ JobExecutorService│  │    RetryHandler      │   │
│  │ (3 priority │  │ (strategy pattern)│  │ (exponential backoff)│   │
│  │  listeners) │  └──────────────────┘  └──────────────────────┘   │
│  └─────────────┘                                                    │
└─────────────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────┐
│   Redis 7        │
│  (status cache)  │
└─────────────────┘
```

---

## Tech Stack

| Layer | Technology |
|-------|------------|
| Backend Framework | Spring Boot 3.3.5 (Java 17) |
| Persistence | PostgreSQL 16, Hibernate ORM, Flyway |
| Messaging | Apache Kafka 7.6.1 |
| Caching | Redis 7 (Spring Data Redis) |
| Build Tool | Maven 3.9 (multi-module) |
| Frontend | React 18, TypeScript, Vite 5 |
| HTTP Client | Axios 1.7 |
| Data Fetching | TanStack React Query 5 |
| UI Components | Radix UI, Lucide React, Recharts |
| Testing | JUnit 5, Testcontainers, Awaitility |
| Containerization | Docker, Docker Compose |

---

## Project Structure

```
job scheduling system/
├── core/                          # Shared domain model (library)
│   └── src/main/java/com/satya/taskqueue/core/
│       ├── domain/                # JPA entities & enums
│       ├── dto/                   # API request/response DTOs
│       ├── event/                 # Kafka message payload
│       └── exception/             # Custom exception hierarchy
│
├── scheduler-service/             # REST API + Kafka producer
│   ├── Dockerfile
│   └── src/main/java/com/satya/taskqueue/scheduler/
│       ├── controller/            # REST endpoints
│       ├── service/               # Business logic
│       ├── kafka/                 # Producer + topic router
│       ├── cache/                 # Redis integration
│       ├── security/              # API key auth filter
│       ├── config/                # Spring configuration
│       └── repository/            # JPA repository
│
├── worker-service/                # Kafka consumer + job executor
│   ├── Dockerfile
│   └── src/main/java/com/satya/taskqueue/worker/
│       ├── consumer/              # Kafka listeners (HIGH/MEDIUM/LOW + DLQ)
│       ├── handler/               # Job handler strategy implementations
│       ├── service/               # Executor dispatch
│       ├── retry/                 # Exponential backoff logic
│       ├── scheduler/             # Stuck job recovery
│       ├── config/                # Kafka consumer config
│       └── repository/            # JPA repository
│
├── dashboard/                     # React frontend
│   └── src/
│       ├── components/            # UI components
│       ├── hooks/                 # React Query data hooks
│       └── api/                   # TypeScript types
│
├── scripts/
│   └── smoke-test.sh              # End-to-end verification
├── docker-compose.yml             # Full local stack
├── pom.xml                        # Maven parent POM
└── .env                           # Environment defaults
```

---

## Services

### Core Module

Framework-agnostic shared library consumed by both services.

**Domain Entities**
- `Job` — aggregate root with UUID PK, JSONB payload, optimistic locking (`@Version`), and state-machine methods
- `JobStatus` — `QUEUED → IN_PROGRESS → COMPLETED / FAILED → DEAD`; illegal transitions throw `InvalidJobStateException`
- `JobPriority` — `HIGH`, `MEDIUM`, `LOW`; determines Kafka topic routing

**DTOs**
- `JobRequest` — inbound API payload with Jakarta Validation
- `JobResponse` — outbound API response

**Events**
- `JobEvent` — Kafka message record containing job metadata and retry count

**Exceptions**
| Exception | Meaning |
|-----------|---------|
| `RetriableJobException` | Transient failure; job will be retried with backoff |
| `NonRetriableJobException` | Permanent failure; job goes straight to DLQ |
| `DuplicateJobException` | Idempotency key collision |
| `JobNotFoundException` | Job ID does not exist |
| `InvalidJobStateException` | Illegal state transition attempt |

---

### Scheduler Service

Owns the database schema (Flyway) and exposes the REST API.

**Responsibilities**
1. Authenticate requests via `X-API-Key` header
2. Validate and persist jobs as `QUEUED` in PostgreSQL
3. Publish `JobEvent` to the appropriate Kafka priority topic (transactional)
4. Serve read requests with Redis → PostgreSQL cache fallback

**Key Components**

| Component | Purpose |
|-----------|---------|
| `JobController` | REST endpoints at `/api/v1/jobs` |
| `JobProducerService` | Transactional DB insert + Kafka publish |
| `JobService` | Read operations with cache-first lookup |
| `JobStatusCacheService` | Redis TTL: 5 min (active), 1 hr (terminal) |
| `ApiKeyAuthFilter` | Validates `X-API-Key` header |
| `JobTopicRouter` | Maps `JobPriority` → Kafka topic name |
| `KafkaTopicConfig` | Auto-creates topics in dev/staging |

**Flyway Migrations**
- `V1__init.sql` — `jobs` table, 7 indexes, auto-update trigger
- `V2__add_retry_fields.sql` — retry backoff columns (`nextRetryAt`, `lastError`, etc.)

---

### Worker Service

Consumes Kafka events and executes jobs with retry logic.

**Responsibilities**
1. Consume jobs from three priority topics concurrently
2. Execute jobs via the `JobHandler` strategy pattern
3. Apply exponential backoff on failure; re-enqueue or route to DLQ
4. Recover stuck `IN_PROGRESS` jobs via scheduled scans

**Key Components**

| Component | Purpose |
|-----------|---------|
| `JobConsumer` | 3 `@KafkaListener` instances (HIGH/MEDIUM/LOW) |
| `DlqConsumer` | Reads `task.dlq` for logging/alerting |
| `JobExecutorService` | Resolves `jobType` → `JobHandler` (O(1) dispatch) |
| `JobHandler` (interface) | Strategy pattern; each handler implements `supportedType()` and `handle(Job)` |
| `RetryHandler` | Exponential backoff; routes to DLQ when retries exhausted |
| `RetryScheduler` | `@Scheduled` task; finds overdue `FAILED` and stuck `IN_PROGRESS` jobs |

**Built-in Job Handlers**

| Handler | Job Type | Notes |
|---------|----------|-------|
| `EmailSendHandler` | `EMAIL_SEND` | Simulates 50 ms send |
| `DataSyncHandler` | `DATA_SYNC` | Stub implementation |
| `ReportGenerateHandler` | `REPORT_GENERATE` | Stub implementation |

**Adding a New Job Type**

Implement the `JobHandler` interface and register it as a Spring `@Component`:

```java
@Component
public class MyHandler implements JobHandler {
    @Override
    public String supportedType() { return "MY_JOB_TYPE"; }

    @Override
    public void handle(Job job) {
        // Execute your business logic here
        // Throw RetriableJobException for transient failures
        // Throw NonRetriableJobException for permanent failures
    }
}
```

**Retry / Backoff Formula**

```
delay = min(initialDelayMs × 2^retryCount, maxDelayMs)
```

Defaults: `initialDelayMs=5000`, `maxDelayMs=300000` (5 min cap)

---

### Dashboard

React + TypeScript SPA for job monitoring and management.

**Features**
- Submit new jobs (type, payload, priority, max retries, scheduled time)
- Browse paginated job list with status/type filtering
- Inspect individual jobs (payload, errors, timestamps)
- View and replay dead-letter queue entries
- Metrics overview (job counts by status, success rate charts)

**Key Components**

| Component | Purpose |
|-----------|---------|
| `JobTable` | Paginated job list with filtering |
| `DlqTable` | Dead-letter queue inspection |
| `SubmitJobForm` | Create new jobs |
| `JobDrawer` | Detailed job view (payload, error, timestamps) |
| `MetricsView` | Charts via Recharts |
| `StatusBadge` / `PriorityBadge` | Visual status indicators |

---

## Job Lifecycle

```
                    ┌─────────────────┐
   submit ──────►   │    QUEUED       │ ◄── requeue (from DEAD)
                    └────────┬────────┘
                             │ worker picks up
                             ▼
                    ┌─────────────────┐
                    │  IN_PROGRESS    │
                    └──┬──────────┬───┘
                       │ success  │ failure
                       ▼          ▼
               ┌───────────┐  ┌─────────┐
               │ COMPLETED │  │ FAILED  │ ◄── retries remaining
               └───────────┘  └────┬────┘       (re-enqueued with backoff)
                                   │
                                   │ retries exhausted / non-retriable
                                   ▼
                              ┌─────────┐
                              │  DEAD   │ ──► task.dlq topic
                              └─────────┘
```

**State Transition Methods (enforced in domain model)**

| Method | From | To |
|--------|------|----|
| `markInProgress()` | QUEUED, FAILED | IN_PROGRESS |
| `markCompleted()` | IN_PROGRESS | COMPLETED |
| `recordAttemptFailure()` | IN_PROGRESS | FAILED or DEAD |
| `markNonRetriable()` | IN_PROGRESS, QUEUED | DEAD |
| `cancel()` | QUEUED | DEAD |
| `requeueFromDlq()` | DEAD | QUEUED |

---

## Kafka Topology

| Topic | Partitions | Purpose |
|-------|-----------|---------|
| `task.high` | 6 | HIGH priority jobs |
| `task.medium` | 3 | MEDIUM priority jobs |
| `task.low` | 1 | LOW priority jobs |
| `task.dlq` | 1 | Dead-letter queue |

**Producer (Scheduler Service)**
- Idempotent: `enable.idempotence=true`, max in-flight=1
- Durability: `acks=all`
- Transactional: DB write + Kafka publish in one logical transaction

**Consumer (Worker Service)**
- Group ID: `task-worker-group`
- Isolation: `read_committed` (exactly-once semantics)
- Acknowledgment: manual (offset committed only after DB write succeeds)
- Concurrency: HIGH=6, MEDIUM=3, LOW=1 (tuned to partition count)

---

## Database Schema

**`jobs` table**

| Column | Type | Notes |
|--------|------|-------|
| `id` | UUID | Primary key (app-generated) |
| `idempotency_key` | VARCHAR(255) | UNIQUE — caller dedup guard |
| `job_type` | VARCHAR(100) | Handler discriminator |
| `payload` | JSONB | Job-specific input data (GIN indexed) |
| `priority` | VARCHAR(10) | HIGH / MEDIUM / LOW |
| `status` | VARCHAR(20) | QUEUED / IN_PROGRESS / COMPLETED / FAILED / DEAD |
| `retry_count` | INT | Failed attempts so far |
| `max_retries` | INT | Max attempts (≤ 10, default 3) |
| `last_error` | TEXT | Most recent error message |
| `failure_reason` | TEXT | Reason for non-retriable failure |
| `next_retry_at` | TIMESTAMPTZ | Earliest time for next retry attempt |
| `correlation_id` | VARCHAR(255) | Distributed tracing ID |
| `scheduled_at` | TIMESTAMPTZ | Earliest processing time |
| `created_at` | TIMESTAMPTZ | Auto-set on insert |
| `updated_at` | TIMESTAMPTZ | Auto-updated via trigger |
| `completed_at` | TIMESTAMPTZ | Set when job reaches terminal state |
| `version` | BIGINT | Optimistic lock counter |

**Indexes**

| Index | Columns | Type | Purpose |
|-------|---------|------|---------|
| `idx_jobs_status_priority` | status, priority | B-tree | Worker polling |
| `idx_jobs_status_created_at` | status, created_at | B-tree | Dashboard queries |
| `idx_jobs_job_type` | job_type | B-tree | Filter by type |
| `idx_jobs_correlation_id` | correlation_id | Partial B-tree | Tracing lookup |
| `idx_jobs_dlq` | status (WHERE DEAD) | Partial B-tree | DLQ inspection |
| `idx_jobs_payload_gin` | payload | GIN | JSONB document queries |
| `idx_jobs_next_retry_at` | next_retry_at (WHERE FAILED) | Partial B-tree | Retry scheduler |

---

## REST API

**Base URL**: `http://localhost:8080/api/v1`

**Authentication**: `X-API-Key: dev-key-1` (header required on all requests)

### Endpoints

| Method | Path | Status | Description |
|--------|------|--------|-------------|
| `POST` | `/jobs` | 202 | Submit a new job |
| `GET` | `/jobs/{id}` | 200 | Get job by UUID |
| `GET` | `/jobs` | 200 | List jobs (paginated, filterable) |
| `GET` | `/jobs/dlq` | 200 | List dead-letter jobs |
| `POST` | `/jobs/{id}/cancel` | 200 | Cancel a QUEUED job |
| `POST` | `/jobs/{id}/requeue` | 202 | Replay a DEAD job |
| `GET` | `/actuator/health` | 200 | Health check |

### Submit a Job

```http
POST /api/v1/jobs
X-API-Key: dev-key-1
Content-Type: application/json

{
  "jobType": "EMAIL_SEND",
  "payload": "{\"to\":\"user@example.com\",\"subject\":\"Hello\"}",
  "priority": "HIGH",
  "maxRetries": 3,
  "idempotencyKey": "optional-caller-dedup-key",
  "correlationId": "optional-trace-id",
  "scheduledAt": "2026-03-18T10:00:00Z"
}
```

**Response (202 Accepted)**:
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "jobType": "EMAIL_SEND",
  "status": "QUEUED",
  "priority": "HIGH",
  "retryCount": 0,
  "maxRetries": 3,
  "createdAt": "2026-03-17T20:35:00Z",
  "updatedAt": "2026-03-17T20:35:00Z"
}
```

### List Jobs (with filters)

```http
GET /api/v1/jobs?status=FAILED&jobType=EMAIL_SEND&page=0&size=20
X-API-Key: dev-key-1
```

---

## Configuration

### Environment Variables (`.env`)

| Variable | Default | Description |
|----------|---------|-------------|
| `POSTGRES_DB` | `taskqueue` | Database name |
| `POSTGRES_USER` | `taskqueue` | Database user |
| `POSTGRES_PASSWORD` | `taskqueue` | Database password |
| `REDIS_HOST` | `redis` | Redis hostname |
| `REDIS_PORT` | `6379` | Redis port |
| `APP_API_KEYS` | `dev-key-1` | Comma-separated API keys |
| `SCHEDULER_PORT` | `8080` | Scheduler service port |
| `WORKER_PORT` | `8081` | Worker service port |

### Key Application Settings

**Scheduler Service** (`scheduler-service/src/main/resources/application.yml`)
- Hikari pool: max=10, min=2
- Redis TTL: 5 min (non-terminal), 1 hr (terminal states)
- Kafka producer: transactional, idempotent, acks=all, retries=3

**Worker Service** (`worker-service/src/main/resources/application.yml`)
- Hikari pool: max=15, min=3 (workers write frequently)
- Flyway: disabled (scheduler owns schema)
- Retry: initialDelayMs=5000, maxDelayMs=300000
- Stuck job threshold: 10 min; scan interval: 60 s
- Graceful shutdown: 60 s

---

## Getting Started

### Prerequisites

- Docker & Docker Compose
- Java 17+ (for local development without Docker)
- Node.js 18+ (for dashboard development)

### Quick Start (Docker Compose)

```bash
# Clone the repository
git clone <repo-url>
cd "job scheduling system"

# Start the full stack
docker compose up -d

# Verify all services are healthy
docker compose ps

# Submit a test job
curl -X POST http://localhost:8080/api/v1/jobs \
  -H "X-API-Key: dev-key-1" \
  -H "Content-Type: application/json" \
  -d '{
    "jobType": "EMAIL_SEND",
    "payload": "{\"to\":\"test@example.com\"}",
    "priority": "HIGH"
  }'

# Open the dashboard
open http://localhost:5173
```

### Service URLs

| Service | URL |
|---------|-----|
| Scheduler API | http://localhost:8080/api/v1/jobs |
| Scheduler Health | http://localhost:8080/actuator/health |
| Worker Health | http://localhost:8081/actuator/health |
| Dashboard | http://localhost:5173 |
| PostgreSQL | localhost:5433 |
| Redis | localhost:6380 |
| Kafka | localhost:9092 |

### Local Development

**Backend services:**
```bash
# Build all modules
mvn clean package -DskipTests

# Run scheduler service
cd scheduler-service && mvn spring-boot:run

# Run worker service (separate terminal)
cd worker-service && mvn spring-boot:run
```

**Dashboard:**
```bash
cd dashboard
npm install
npm run dev   # starts at http://localhost:5173
```

### Run Smoke Tests

```bash
./scripts/smoke-test.sh
```

The smoke test:
1. Waits for the scheduler to be healthy (60 s timeout)
2. Submits HIGH, MEDIUM, and LOW priority jobs
3. Polls until all jobs reach `COMPLETED` (30 s timeout)
4. Tests an unknown job type (expects DLQ routing)
5. Tests the requeue endpoint (`DEAD → QUEUED`)

---

## Testing

**Integration tests** use Testcontainers to spin up real PostgreSQL and Kafka instances:

```bash
# Run all tests
mvn test

# Run tests for a specific module
mvn test -pl scheduler-service
mvn test -pl worker-service
```

**Test dependencies:**
- `Testcontainers` — PostgreSQL & Kafka test containers
- `Awaitility` — async condition assertions (wait until job is COMPLETED)
- `JUnit 5` — parameterized tests and lifecycle management
- `Spring Boot Test` — `@SpringBootTest`, `@DataJpaTest`

---

## Key Design Decisions

| Decision | Rationale |
|----------|-----------|
| App-generated UUID for job ID | Known before DB insert; simplifies Kafka message construction |
| Idempotency key with UNIQUE constraint | Guards against duplicate submissions at DB level |
| JSONB payload (PostgreSQL) | Flexible schema + GIN index enables `@>` operator queries |
| Optimistic locking (`@Version`) | Prevents lost updates when multiple workers race to claim a job |
| State machine in domain model | Illegal transitions are impossible (throws `InvalidJobStateException`) |
| Transactional Kafka producer | Best-effort atomicity between DB write and Kafka publish |
| Idempotent Kafka producer | Exactly-once delivery semantics per partition |
| Manual offset ACK mode | Offset committed only after DB write succeeds (no job loss on worker crash) |
| Priority-based routing (3 topics) | HIGH jobs never starve behind LOW-priority work |
| Exponential backoff with cap | Prevents thundering herd on retry spikes; 5 min maximum delay |
| DLQ pattern | Failed jobs are preserved for inspection and manual replay |
| Redis status cache | Hot-path read optimization; PostgreSQL is the source of truth |
| Partial indexes | DLQ and retry indexes only cover relevant rows (space-efficient) |
| 12-factor config | All runtime values via environment variables; `.env` provides local defaults |

---

## Operational Features

| Feature | Details |
|---------|---------|
| Health checks | `/actuator/health` on both services; Docker Compose health checks |
| Graceful shutdown | SIGTERM waits up to 60 s for in-flight jobs to complete |
| Metrics | Prometheus-compatible at `/actuator/metrics` |
| Distributed tracing | Optional `correlationId` field propagated through Kafka events |
| Scheduled jobs | `scheduledAt` field delays processing until a future time |
| Stuck job recovery | Scheduler scans for `IN_PROGRESS` jobs older than 10 min and re-queues them |
| DLQ inspection | Dedicated `/jobs/dlq` endpoint and dashboard view |
| Manual replay | `POST /jobs/{id}/requeue` replays any `DEAD` job without code changes |
| Concurrent processing | Per-priority concurrency (HIGH=6, MEDIUM=3, LOW=1) tuned to partition count |
| Schema versioning | Flyway migrations ensure safe, incremental schema evolution |
