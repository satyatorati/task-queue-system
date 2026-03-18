# Quick Start

**Prerequisite:** Docker Desktop running

```bash
git clone <your-repo-url>
cd task-queue-system

docker compose up --build -d
bash scripts/smoke-test.sh
```

| Service | URL |
|---------|-----|
| Dashboard | http://localhost:5173 |
| Scheduler API | http://localhost:8080/actuator/health |
| Worker API | http://localhost:8081/actuator/health |

---

**Useful commands**

```bash
# Tail logs from all services
docker compose logs -f

# Tail a single service
docker compose logs -f scheduler-service

# Stop everything and wipe data volumes
docker compose down -v

# Rebuild after code changes
docker compose up --build -d
```

**Default API key** (for curl / Postman): `dev-key-1`

```bash
# Submit a job manually
curl -X POST http://localhost:8080/api/v1/jobs \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-key-1" \
  -d '{"jobType":"EMAIL_SEND","payload":"{\"to\":\"you@example.com\"}","priority":"HIGH","maxRetries":3}'
```
