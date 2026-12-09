# HubSpot Deals ETL Service - API Documentation

## 📋 Table of Contents
1. [Overview](#overview)
2. [Authentication](#authentication)
3. [Base URLs & Environments](#base-urls--environments)
4. [Common Response Formats](#common-response-formats)
5. [API Endpoints](#api-endpoints)
   - [Scan Endpoints](#scan-endpoints)
   - [Results Endpoints](#results-endpoints)
   - [Pipeline & Maintenance Endpoints](#pipeline--maintenance-endpoints)
   - [Health & Stats Endpoints](#health--stats-endpoints)
6. [Error Responses & Status Codes](#error-responses--status-codes)
7. [Complete Workflow Examples](#complete-workflow-examples)

---

## 🔍 Overview

The **HubSpot Deals ETL Service** (`hubspot_deals`) is a Flask-RESTX + DLT microservice that extracts CRM Deals data from HubSpot via REST API v3 and loads normalized, tenant-isolated records into PostgreSQL with cursor checkpointing, pause/resume, and Swagger OpenAPI documentation.

- **Service Name**: `hubspot_deals`
- **API Version**: `1.0.0`
- **API Prefix**: `/api/v1`
- **Content-Type**: `application/json`
- **Interactive Swagger UI**: `/docs/`

---

## 🔐 Authentication

### Service API Access & HubSpot Credentials

This service accepts a **HubSpot Private App Access Token** inside the `POST /api/v1/scan/start` request body under `config.auth.accessToken`:

- **Required HubSpot Scope**: `crm.objects.deals.read`
- **Token Encryption**: Upon job creation, `config.auth` is encrypted using Fernet (`PBKDF2HMAC-SHA512`) before persistence in PostgreSQL and never returned in plaintext in status/list responses.
- **Per-Tenant Isolation**: Each `organizationId` maps to an isolated PostgreSQL schema (`hubspot_deals_<organizationId>`).

---

## 🌐 Base URLs & Environments

| Environment | Base URL | Swagger UI | Port |
|---|---|---|---|
| **Development** | `http://localhost:5200` | `http://localhost:5200/docs/` | `5200` |
| **Staging** | `http://localhost:5201` | `http://localhost:5201/docs/` | `5201` |
| **Production** | `http://localhost:5202` | `http://localhost:5202/docs/` | `5202` |

---

## 📊 Common Response Formats

### Success Envelope
```json
{
  "success": true,
  "data": {},
  "message": "Operation completed successfully"
}
```

### Error Envelope
```json
{
  "success": false,
  "message": "Human-readable error description",
  "error": "Error details",
  "validation_errors": {}
}
```

---

## 🔌 API Endpoints

### Scan Endpoints

#### 1. Start Deal Extraction Scan — `POST /api/v1/scan/start`

Initiates an asynchronous HubSpot Deals DLT extraction job.

##### Request Schema (`ScanRequest`)
```json
{
  "config": {
    "scanId": "hubspot-deals-scan-001",
    "organizationId": "portal-12345678",
    "type": ["deal"],
    "auth": {
      "accessToken": "pat-na1-xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
    },
    "filters": {
      "properties": [
        "dealname",
        "amount",
        "dealstage",
        "pipeline",
        "dealtype",
        "description",
        "closedate",
        "createdate",
        "hs_lastmodifieddate"
      ],
      "includeArchived": false,
      "checkpointInterval": 5,
      "dateRange": {
        "startDate": "2026-01-01",
        "endDate": "2026-12-31"
      }
    }
  }
}
```

##### Request Parameters

| Field | Type | Required | Description |
|---|---|---|---|
| `config.scanId` | string | **Yes** | Unique scan ID (`^[a-zA-Z0-9_-]+$`, max 255 chars) |
| `config.organizationId` | string | **Yes** | Tenant / HubSpot portal ID (1–255 chars) |
| `config.type` | array[string] | **Yes** | Must contain `"deal"` or `"deals"` |
| `config.auth.accessToken` | string | **Yes** | HubSpot Private App access token (min 10 chars) |
| `config.filters.properties` | array[string] | No | Specific HubSpot deal property names to extract |
| `config.filters.includeArchived` | boolean | No | Include archived deals (default: `false`) |
| `config.filters.checkpointInterval` | integer | No | Save checkpoint every N pages (default: `5`) |
| `config.filters.dateRange` | object | No | Optional `startDate` / `endDate` (`YYYY-MM-DD`) filter |

##### Responses

- **`202 Accepted`**:
```json
{
  "success": true,
  "scanId": "hubspot-deals-scan-001",
  "status": "initializing",
  "message": "Scan initialization accepted and is now processing in the background."
}
```
- **`400 Bad Request`**: Validation failure (missing `accessToken`, invalid `scanId`, invalid `type`).
- **`409 Conflict`**: A scan with the given `scanId` already exists.
- **`500 Internal Server Error`**: Unexpected server failure.

---

#### 2. Get Scan Status — `GET /api/v1/scan/{scan_id}/status`

Retrieves current job status, timing, extracted record count, and latest checkpoint info.

##### Response (`200 OK`)
```json
{
  "success": true,
  "data": {
    "scanId": "hubspot-deals-scan-001",
    "organizationId": "portal-12345678",
    "type": "deal",
    "status": "completed",
    "startTime": "2026-12-09T02:00:00+00:00",
    "endTime": "2026-12-09T02:00:04+00:00",
    "lastHeartbeat": "2026-12-09T02:00:04+00:00",
    "recordsExtracted": 5,
    "duration": 4.12,
    "errorMessage": null,
    "metadata": {
      "pipeline_name": "hubspot_deals_extraction",
      "destination": "postgres",
      "dataset_name": "hubspot_deals_portal_12345678",
      "source_type": "hubspot_deals",
      "extraction_summary": {
        "total_records": 5
      }
    },
    "checkpointInfo": {
      "latestCheckpoint": {
        "phase": "deals_completed",
        "recordsProcessed": 5,
        "pageNumber": 1,
        "cursor": null
      },
      "lastCheckpointAt": "2026-12-09T02:00:04+00:00"
    }
  }
}
```

- **`404 Not Found`**: `No scan found with ID: <scan_id>`

---

#### 3. Pause Scan — `POST /api/v1/scan/{scan_id}/pause`
Pauses a `running` or `pending` scan and saves its current cursor checkpoint.

#### 4. Resume Scan — `POST /api/v1/scan/{scan_id}/resume`
Resumes a `paused` or `crashed` scan from its latest saved cursor checkpoint (`202 Accepted` / `200 OK`).

#### 5. Cancel Scan — `POST /api/v1/scan/{scan_id}/cancel`
Cancels a `pending` or `running` scan (`200 OK`, or `400 Bad Request` if already `completed`/`failed`/`cancelled`).

#### 6. List Scans — `GET /api/v1/scan/list`
Query parameters: `organizationId` (optional), `limit` (default `20`, max `100`), `offset` (default `0`).

#### 7. Scan Statistics — `GET /api/v1/scan/statistics`
Query parameters: `organizationId` (optional). Returns total jobs, status breakdown, recent jobs, and total records extracted.

#### 8. Remove Scan & Data — `DELETE /api/v1/scan/{scan_id}/remove`
Deletes extracted deal records matching `_scan_id` from PostgreSQL and removes the job & checkpoint metadata (`200 OK`, `400 Bad Request` if still active, `404 Not Found` if missing).

---

### Results Endpoints

#### 9. Get Available Tables — `GET /api/v1/results/{scan_id}/tables`

##### Response (`200 OK`)
```json
{
  "success": true,
  "data": {
    "scanId": "hubspot-deals-scan-001",
    "datasetName": "hubspot_deals_portal_12345678",
    "tables": [
      {
        "name": "deals",
        "rowCount": 5,
        "extractedCount": 5
      },
      {
        "name": "deal_properties",
        "rowCount": 42,
        "extractedCount": 42
      }
    ],
    "totalTables": 2
  }
}
```

#### 10. Get Scan Results — `GET /api/v1/results/{scan_id}/result`

Query parameters: `tableName` (default: `deals`), `limit` (default `100`, max `500`), `offset` (default `0`).

##### Response (`200 OK`)
```json
{
  "success": true,
  "data": {
    "scanId": "hubspot-deals-scan-001",
    "tableName": "deals",
    "records": [
      {
        "id": "19482736451",
        "dealname": "Enterprise Analytics Platform - Mid-Market",
        "amount": 25000.0,
        "dealstage": "presentationscheduled",
        "pipeline": "default",
        "dealtype": "newbusiness",
        "description": "Annual platform license for 150 seats.",
        "closedate": "2026-06-30T18:00:00+00:00",
        "createdate": "2026-05-01T10:15:30.123000+00:00",
        "hs_is_closed": false,
        "hs_is_closed_won": false,
        "archived": false,
        "_extracted_at": "2026-12-09T02:00:03.500000+00:00",
        "_scan_id": "hubspot-deals-scan-001",
        "_tenant_id": "portal-12345678"
      }
    ],
    "pagination": {
      "total": 5,
      "limit": 100,
      "offset": 0,
      "hasMore": false,
      "totalPages": 1
    },
    "availableTables": ["deals", "deal_properties"],
    "columns": ["id", "dealname", "amount", "dealstage", "closedate", "_extracted_at", "_scan_id", "_tenant_id"]
  }
}
```

---

### Pipeline & Maintenance Endpoints

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/api/v1/pipeline/info` | Returns DLT pipeline name, destination (`postgres`), source type (`hubspot_deals`), and DB health |
| `POST` | `/api/v1/maintenance/cleanup` | Removes jobs older than `daysOld` (body: `{"daysOld": 7}`) |
| `POST` | `/api/v1/maintenance/detect-crashed` | Marks `running` jobs without a heartbeat in `timeoutMinutes` (1–60) as `crashed` |

---

### Health & Stats Endpoints

#### Health Check — `GET /health` (also aliased at `GET /api/health` and `GET /api/v1/health`)
```json
{
  "status": "healthy",
  "timestamp": "2026-12-09T02:00:00.000000+00:00",
  "service": "hubspot_deals_extraction",
  "pipeline": {
    "pipeline_name": "hubspot_deals_extraction",
    "destination_type": "postgres",
    "source_type": "hubspot_deals",
    "database_health": {
      "healthy": true,
      "database": "hubspot_deals_data_dev",
      "host": "postgres_dev"
    },
    "supports_checkpoints": true
  }
}
```

#### Service Statistics — `GET /api/v1/stats`
Returns job counts, database schema statistics, and total records extracted.

---

## ⚠️ Error Responses & Status Codes

| HTTP Status | Meaning | Example Cause |
|---|---|---|
| `200 OK` | Request succeeded | Health check, scan status, results fetch, cancel, remove |
| `202 Accepted` | Async job accepted | `POST /api/v1/scan/start` |
| `400 Bad Request` | Validation or state error | Missing `accessToken`, invalid `type`, querying results before completion |
| `401 Unauthorized` | HubSpot auth failure | Invalid/expired Private App token (recorded on job failure) |
| `404 Not Found` | Resource does not exist | Unknown `scan_id` |
| `409 Conflict` | Duplicate resource | `scanId` already exists |
| `429 Too Many Requests` | Rate limit exceeded | Upstream HubSpot or service rate limit |
| `500 Internal Server Error` | Unexpected server error | Unhandled database or runtime error |
| `503 Service Unavailable` | Dependency unhealthy | PostgreSQL unreachable during health check |

---

## 📚 Complete Workflow Examples

### 1. Health Check
```bash
curl -s http://localhost:5200/health | jq .
```

### 2. Start a HubSpot Deals Extraction Scan
```bash
curl -X POST http://localhost:5200/api/v1/scan/start \
  -H "Content-Type: application/json" \
  -d '{
    "config": {
      "scanId": "hubspot-deals-test-001",
      "organizationId": "test-portal-001",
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

### 3. Monitor Scan Status
```bash
curl -s http://localhost:5200/api/v1/scan/hubspot-deals-test-001/status | jq .
```

### 4. Fetch Extracted Deals
```bash
# List tables
curl -s http://localhost:5200/api/v1/results/hubspot-deals-test-001/tables | jq .

# Fetch paginated deals
curl -s "http://localhost:5200/api/v1/results/hubspot-deals-test-001/result?tableName=deals&limit=50&offset=0" | jq .
```

### 5. Pause & Resume a Scan (Checkpoint Testing)
```bash
# Pause mid-scan
curl -X POST http://localhost:5200/api/v1/scan/hubspot-deals-test-001/pause

# Resume from saved cursor checkpoint
curl -X POST http://localhost:5200/api/v1/scan/hubspot-deals-test-001/resume
```

### 6. Clean Up Test Scan
```bash
curl -X DELETE http://localhost:5200/api/v1/scan/hubspot-deals-test-001/remove
```
