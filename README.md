# HubSpot Deals ETL Service (`hubspot-deals-etl`)

A production-ready Flask-RESTX + DLT (Data Load Tool) microservice for extracting CRM Deals data from HubSpot API v3 and loading normalized, tenant-isolated records into PostgreSQL with cursor pagination, rate-limit compliance, checkpointing, and Swagger OpenAPI documentation.

## ✨ Features

- **HubSpot CRM API v3 Integration**: Extracts deals via `/crm/v3/objects/deals` and deal property schemas via `/crm/v3/properties/deals` using Private App Bearer tokens.
- **Rate-Limit Compliance**: Built-in sliding-window rate limiter (**150 requests / 10 seconds**) with `Retry-After` / `X-HubSpot-RateLimit-*` backoff.
- **DLT Pipeline & Multi-Tenancy**: Loads normalized, typed deals (`amount`, `closedate`, `createdate`, `dealstage`, `hs_is_closed`, etc.) into tenant-isolated PostgreSQL schemas (`hubspot_deals_<organizationId>`).
- **Cursor Checkpointing & Pause/Resume**: Saves progress every N pages in PostgreSQL (`job_checkpoints`) for fault-tolerant recovery.
- **Flask-RESTX + Swagger UI**: Interactive OpenAPI documentation at `/docs/` with Marshmallow request validation.
- **Multi-Environment Docker**: Pre-configured environments for **dev (`5200`)**, **staging (`5201`)**, and **production (`5202`)**.

---

## 📁 Project Structure

```text
hubspot-deals-etl/
├── README.md
├── docker-compose.yml              # Multi-environment Docker orchestration (5200/5201/5202)
├── Dockerfile.dev                  # Development container
├── Dockerfile.stage                # Staging container
├── Dockerfile.prod                 # Production container
├── requirements.txt                # Python dependencies
├── .env.example                    # Environment variables template (no secrets)
├── .gitignore
├── app.py                          # Flask application factory & /health alias
├── wsgi.py                         # Gunicorn WSGI entry point
├── config.py                       # Environment-aware configuration (Config, Dev/Stage/Prod)
├── encrypter.py                    # Fernet PBKDF2 token encryption
├── loki_logger.py                  # Structured JSON logging
├── utils.py                        # Dataset naming, serialization, SQL helpers
├── api/
│   ├── routes.py                   # REST API endpoints (/api/v1/...)
│   ├── schemas.py                  # Marshmallow input validation schemas
│   └── swagger_schemas.py          # OpenAPI / Swagger UI models
├── services/
│   ├── hubspot_api_service.py      # HubSpot CRM API v3 client with rate limiting & retries
│   ├── data_source.py              # DLT deals & deal_properties resources with checkpoints
│   ├── extraction_service.py       # DLT pipeline orchestrator
│   ├── job_service.py              # Job & checkpoint persistence
│   └── database_service.py         # Paginated results & schema inspection
├── models/
│   ├── database.py                 # SQLAlchemy engine & health checks
│   └── models.py                   # Job & JobCheckpoint ORM models
├── docs/
│   ├── api-integration.md          # HubSpot CRM Deals API v3 integration guide
│   ├── database-schema.md          # PostgreSQL schema, type mapping, indexes & DDL
│   └── api-documentation.md        # Service REST API reference & examples
├── tests/                          # Automated unit, integration & checkpoint tests
└── test-results/                   # Verification outputs, logs & DB verification reports
```

---

## 📚 Documentation

- **[HubSpot API Integration Guide](docs/api-integration.md)** — HubSpot CRM v3 `/crm/v3/objects/deals` endpoints, auth, query parameters, sample JSON, rate limits, and deal properties.
- **[Database Schema Design](docs/database-schema.md)** — HubSpot-to-PostgreSQL type mapping, ETL metadata (`_extracted_at`, `_scan_id`, `_tenant_id`), indexes, DDL, and multi-tenant isolation.
- **[Service API Documentation](docs/api-documentation.md)** — Full REST endpoint reference, schemas, status codes, and example requests.

---

## 🚀 Quick Start

### 1. Prerequisites
- Docker & Docker Compose
- Python 3.11+ (for local development/tests)
- A HubSpot Developer / Test Account with a **Private App** (`DLT Deals Extractor`) configured with scope **`crm.objects.deals.read`**

### 2. Configure Environment
```bash
cp .env.example .env
# Review .env and update DB_PASSWORD / SECRET_KEY for non-dev environments.
# Never commit .env or real HubSpot access tokens!
```

### 3. Start Services with Docker Compose
```bash
# Development environment (Port 5200 + PostgreSQL + Redis)
docker-compose up -d --build

# Check container status
docker-compose ps
```

- **Staging** (`5201`): `docker-compose --profile stage up -d --build`
- **Production** (`5202`): `docker-compose --profile prod up -d --build`

### 4. Verify Health & Swagger UI
```bash
# Health check
curl http://localhost:5200/health

# API health check
curl http://localhost:5200/api/v1/health
```
Open Swagger UI in your browser: **`http://localhost:5200/docs/`**

---

## 🔄 Running a HubSpot Deals Extraction Scan

### 1. Start a Scan
```bash
curl -X POST http://localhost:5200/api/v1/scan/start \
  -H "Content-Type: application/json" \
  -d '{
    "config": {
      "scanId": "hubspot-deals-test-001",
      "organizationId": "portal-test-001",
      "type": ["deal"],
      "auth": {
        "accessToken": "pat-na1-your-hubspot-token-here"
      },
      "filters": {
        "includeArchived": false,
        "checkpointInterval": 5
      }
    }
  }'
```

### 2. Check Scan Status
```bash
curl http://localhost:5200/api/v1/scan/hubspot-deals-test-001/status
```

### 3. Retrieve Extracted Deals
```bash
# List tables in the tenant schema
curl http://localhost:5200/api/v1/results/hubspot-deals-test-001/tables

# Fetch extracted deals
curl "http://localhost:5200/api/v1/results/hubspot-deals-test-001/result?tableName=deals&limit=50&offset=0"
```

### 4. Verify Directly in PostgreSQL
```bash
docker-compose exec postgres_dev psql -U postgres -d hubspot_deals_data_dev -c \
  "SELECT id, dealname, amount, dealstage, closedate, _scan_id, _tenant_id FROM hubspot_deals_portal_test_001.deals ORDER BY amount;"
```

---

## 🧪 Running Tests

```bash
# Install dependencies locally (inside virtualenv)
pip install -r requirements.txt pytest

# Run automated test suite
pytest tests/ -v
```

Test results, API verification logs, and database verification outputs are stored in [`test-results/`](test-results/).

---

## 🔒 Security Best Practices

- HubSpot Private App access tokens are supplied dynamically per scan request and encrypted at rest using Fernet (`PBKDF2HMAC-SHA512`).
- `.env` and `.dlt/secrets.toml` are excluded via `.gitignore`. Only `.env.example` with placeholder values is committed.
