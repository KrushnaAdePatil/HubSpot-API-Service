# HubSpot Deals ETL Service - Database Schema Design

This document defines the PostgreSQL database schema for the `hubspot-deals-etl` (`hubspot_deals`) service, covering both the job orchestration/checkpoint tables managed by SQLAlchemy and the multi-tenant DLT target tables storing extracted HubSpot Deals data.

---

## 📋 Overview

The database architecture separates **control-plane metadata** (`public` schema) from **tenant-isolated extracted data** (`hubspot_deals_<tenant_id>` schemas):

1. **`jobs`** *(Control Plane)* — Scan lifecycle tracking, encrypted credentials, progress, and summary metadata.
2. **`job_checkpoints`** *(Control Plane)* — Cursor-based pagination checkpoints enabling pause/resume and crash recovery.
3. **`deals`** *(Tenant Data Plane)* — Normalized HubSpot CRM Deals records with typed columns and ETL metadata (`_extracted_at`, `_scan_id`, `_tenant_id`).
4. **`deal_properties`** *(Tenant Data Plane)* — HubSpot deal property schema definitions extracted alongside deals for field lineage.

---

## 🔄 HubSpot Property Type to PostgreSQL Mapping

| HubSpot Property Type | HubSpot Field Type | PostgreSQL Type | Transformation Notes |
|---|---|---|---|
| `string` | `text`, `textarea` | `TEXT` / `VARCHAR(255)` | Trimmed string; `NULL` when empty |
| `number` | `number`, `currency` | `NUMERIC(18, 2)` / `DOUBLE PRECISION` | Parsed from numeric string (e.g., `"25000"` → `25000.00`); `NULL` if empty/invalid |
| `datetime` | `date` (ISO-8601) | `TIMESTAMPTZ` | Parsed from ISO-8601 UTC string (or epoch ms) into timezone-aware UTC timestamp |
| `date` | `date` | `DATE` | Parsed from `YYYY-MM-DD` or ISO timestamp |
| `enumeration` | `select`, `radio` | `VARCHAR(100)` | Stored as internal option value (e.g., `closedwon`, `newbusiness`) |
| `bool` | `booleancheckbox` | `BOOLEAN` | Parsed from `"true"`/`"false"` strings into native `BOOLEAN` |
| `json` / arrays | associations / lists | `JSONB` | Stored as structured JSONB (used for `raw_properties` or association IDs) |

---

## 🏗️ Table Schemas & DDL Statements

### 1. Control-Plane Tables (`public` schema)

#### `jobs` Table
Stores scan configuration (with Fernet-encrypted `auth`), job status, heartbeats, and extracted record totals.

```sql
CREATE TABLE IF NOT EXISTS jobs (
    id                  VARCHAR(255) PRIMARY KEY,
    "organizationId"    VARCHAR(255) NOT NULL,
    type                VARCHAR(50)  NOT NULL DEFAULT 'deal',
    status              VARCHAR(50)  NOT NULL DEFAULT 'pending',
    "startTime"         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    "endTime"           TIMESTAMPTZ  NULL,
    "lastHeartbeat"     TIMESTAMPTZ  NULL,
    "recordsExtracted"  INTEGER      DEFAULT 0,
    "errorMessage"      TEXT         NULL,
    config              JSONB        NULL,
    job_metadata        JSONB        NULL,
    CONSTRAINT chk_jobs_status CHECK (
        status IN ('pending', 'running', 'completed', 'paused', 'failed', 'cancelled', 'crashed', 'resuming')
    ),
    CONSTRAINT chk_jobs_records_non_negative CHECK ("recordsExtracted" >= 0)
);

CREATE INDEX IF NOT EXISTS idx_jobs_org_id ON jobs ("organizationId");
CREATE INDEX IF NOT EXISTS idx_jobs_status_start ON jobs (status, "startTime" DESC);
CREATE INDEX IF NOT EXISTS idx_jobs_org_status ON jobs ("organizationId", status);
```

#### `job_checkpoints` Table
Tracks cursor progress every N pages (plus pause, cancel, error, and completion checkpoints).

```sql
CREATE TABLE IF NOT EXISTS job_checkpoints (
    id                      SERIAL       PRIMARY KEY,
    job_id                  VARCHAR(255) NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    "createdAt"             TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    phase                   VARCHAR(50)  NOT NULL,
    "recordsProcessed"      INTEGER      DEFAULT 0,
    "totalEstimated"        INTEGER      NULL,
    cursor                  VARCHAR(500) NULL,
    "pageNumber"            INTEGER      DEFAULT 0,
    "batchSize"             INTEGER      DEFAULT 100,
    "lastProcessedId"       VARCHAR(255) NULL,
    "lastProcessedTimestamp" TIMESTAMPTZ NULL,
    checkpoint_data         JSONB        NULL
);

CREATE INDEX IF NOT EXISTS idx_checkpoints_job_created
    ON job_checkpoints (job_id, "createdAt" DESC);
```

---

### 2. Tenant Data-Plane Tables (`hubspot_deals_<tenant_id>` schema)

Each organization/tenant (`organizationId`, e.g. HubSpot Portal ID) receives an isolated PostgreSQL schema `hubspot_deals_<tenant_id>` created and managed by DLT (`dlt.pipeline(..., dataset_name="hubspot_deals_<tenant_id>")`).

#### `deals` Table

| Column Name | PostgreSQL Type | Constraints / Key | Description |
|---|---|---|---|
| `id` | `VARCHAR(64)` | `PRIMARY KEY` | HubSpot Deal ID (`hs_object_id`) |
| `dealname` | `VARCHAR(512)` | `NULL` | Deal name/title |
| `amount` | `NUMERIC(18, 2)` | `NULL` | Deal monetary value |
| `dealstage` | `VARCHAR(100)` | `NULL, INDEX` | Pipeline stage (e.g., `qualifiedtobuy`, `presentationscheduled`, `closedwon`, `closedlost`) |
| `pipeline` | `VARCHAR(100)` | `NULL` | HubSpot sales pipeline ID (`default`, etc.) |
| `dealtype` | `VARCHAR(100)` | `NULL` | Deal type (`newbusiness`, `existingbusiness`) |
| `description` | `TEXT` | `NULL` | Deal description |
| `closedate` | `TIMESTAMPTZ` | `NULL, INDEX` | Expected or actual deal close date (UTC) |
| `createdate` | `TIMESTAMPTZ` | `NULL, INDEX` | HubSpot deal creation timestamp (UTC) |
| `hs_lastmodifieddate` | `TIMESTAMPTZ` | `NULL, INDEX` | HubSpot last modified timestamp (UTC) |
| `hubspot_owner_id` | `VARCHAR(64)` | `NULL` | Assigned HubSpot owner ID |
| `deal_currency_code` | `VARCHAR(16)` | `NULL` | ISO currency code (e.g., `USD`) |
| `hs_deal_stage_probability` | `DOUBLE PRECISION` | `NULL` | Stage win probability (`0.0` – `1.0`) |
| `hs_forecast_amount` | `NUMERIC(18, 2)` | `NULL` | Weighted forecast amount |
| `hs_closed_amount` | `NUMERIC(18, 2)` | `NULL` | Final closed amount |
| `hs_is_closed` | `BOOLEAN` | `NULL` | Whether deal is closed |
| `hs_is_closed_won` | `BOOLEAN` | `NULL` | Whether deal is closed won |
| `hs_is_closed_lost` | `BOOLEAN` | `NULL` | Whether deal is closed lost |
| `hs_priority` | `VARCHAR(50)` | `NULL` | Deal priority (`low`, `medium`, `high`) |
| `hs_next_step` | `TEXT` | `NULL` | Next action for deal |
| `days_to_close` | `INTEGER` | `NULL` | Days between create and close |
| `num_associated_contacts` | `INTEGER` | `NULL` | Associated contacts count |
| `archived` | `BOOLEAN` | `NOT NULL DEFAULT FALSE` | HubSpot archived flag |
| `created_at` | `TIMESTAMPTZ` | `NULL` | HubSpot object `createdAt` |
| `updated_at` | `TIMESTAMPTZ` | `NULL` | HubSpot object `updatedAt` |
| `raw_properties` | `JSONB` | `NULL` | Full raw properties dictionary (including any custom fields) |
| `_extracted_at` | `TIMESTAMPTZ` | `NOT NULL, INDEX` | UTC timestamp when ETL extracted the record |
| `_scan_id` | `VARCHAR(255)` | `NOT NULL, INDEX` | Scan ID (`jobs.id`) that produced this row |
| `_tenant_id` | `VARCHAR(255)` | `NOT NULL, INDEX` | Tenant / organization identifier (`organizationId`) |
| `_page_number` | `INTEGER` | `NULL` | API page number where record was fetched |
| `_source_service` | `VARCHAR(64)` | `NOT NULL` | Service identifier (`hubspot_deals`) |
| `_dlt_load_id` | `VARCHAR(255)` | DLT system column | DLT batch load identifier |
| `_dlt_id` | `VARCHAR(255)` | DLT system column | DLT unique row identifier |

```sql
-- Example DDL for tenant schema: hubspot_deals_<tenant_id>
CREATE SCHEMA IF NOT EXISTS hubspot_deals_tenant_001;

CREATE TABLE IF NOT EXISTS hubspot_deals_tenant_001.deals (
    id                          VARCHAR(64) PRIMARY KEY,
    dealname                    VARCHAR(512),
    amount                      NUMERIC(18, 2),
    dealstage                   VARCHAR(100),
    pipeline                    VARCHAR(100),
    dealtype                    VARCHAR(100),
    description                 TEXT,
    closedate                   TIMESTAMPTZ,
    createdate                  TIMESTAMPTZ,
    hs_lastmodifieddate         TIMESTAMPTZ,
    hubspot_owner_id            VARCHAR(64),
    deal_currency_code          VARCHAR(16),
    hs_deal_stage_probability   DOUBLE PRECISION,
    hs_forecast_amount          NUMERIC(18, 2),
    hs_closed_amount            NUMERIC(18, 2),
    hs_is_closed                BOOLEAN,
    hs_is_closed_won            BOOLEAN,
    hs_is_closed_lost           BOOLEAN,
    hs_priority                 VARCHAR(50),
    hs_next_step                TEXT,
    days_to_close               INTEGER,
    num_associated_contacts     INTEGER,
    archived                    BOOLEAN NOT NULL DEFAULT FALSE,
    created_at                  TIMESTAMPTZ,
    updated_at                  TIMESTAMPTZ,
    raw_properties              JSONB,

    -- ETL Metadata Fields
    _extracted_at               TIMESTAMPTZ NOT NULL,
    _scan_id                    VARCHAR(255) NOT NULL,
    _tenant_id                  VARCHAR(255) NOT NULL,
    _page_number                INTEGER,
    _source_service             VARCHAR(64) NOT NULL DEFAULT 'hubspot_deals'
);
```

#### `deal_properties` Table (Optional Schema Catalog)

```sql
CREATE TABLE IF NOT EXISTS hubspot_deals_tenant_001.deal_properties (
    id              VARCHAR(255) PRIMARY KEY, -- property internal name
    name            VARCHAR(255) NOT NULL,
    label           VARCHAR(255),
    type            VARCHAR(64),
    field_type      VARCHAR(64),
    description     TEXT,
    group_name      VARCHAR(128),
    _extracted_at   TIMESTAMPTZ NOT NULL,
    _scan_id        VARCHAR(255) NOT NULL,
    _tenant_id      VARCHAR(255) NOT NULL
);
```

---

## ⚡ Performance Indexes

```sql
-- Tenant & Scan Isolation Indexes
CREATE INDEX IF NOT EXISTS idx_deals_tenant_id
    ON hubspot_deals_tenant_001.deals (_tenant_id);

CREATE INDEX IF NOT EXISTS idx_deals_scan_id
    ON hubspot_deals_tenant_001.deals (_scan_id);

CREATE INDEX IF NOT EXISTS idx_deals_tenant_scan
    ON hubspot_deals_tenant_001.deals (_tenant_id, _scan_id);

-- Deal Stage & Pipeline Analytics Indexes
CREATE INDEX IF NOT EXISTS idx_deals_stage_pipeline
    ON hubspot_deals_tenant_001.deals (pipeline, dealstage);

CREATE INDEX IF NOT EXISTS idx_deals_tenant_stage
    ON hubspot_deals_tenant_001.deals (_tenant_id, dealstage);

-- Date & Incremental Sync Indexes
CREATE INDEX IF NOT EXISTS idx_deals_closedate
    ON hubspot_deals_tenant_001.deals (closedate DESC);

CREATE INDEX IF NOT EXISTS idx_deals_createdate
    ON hubspot_deals_tenant_001.deals (createdate DESC);

CREATE INDEX IF NOT EXISTS idx_deals_lastmodified
    ON hubspot_deals_tenant_001.deals (hs_lastmodifieddate DESC);

CREATE INDEX IF NOT EXISTS idx_deals_extracted_at
    ON hubspot_deals_tenant_001.deals (_extracted_at DESC, id);

-- JSONB GIN index for ad-hoc custom property queries
CREATE INDEX IF NOT EXISTS idx_deals_raw_properties_gin
    ON hubspot_deals_tenant_001.deals USING GIN (raw_properties);
```

---

## 🔒 Multi-Tenant Data Isolation Plan

1. **Schema-Level Isolation (`dataset_name`)**:
   - `utils.build_dataset_name(organization_id, prefix="hubspot_deals")` maps each `organizationId` (HubSpot Portal ID / Tenant ID) to a dedicated PostgreSQL schema: `hubspot_deals_<sanitized_org_id>`.
   - Queries in `DatabaseService` always target `"<dataset_name>"."deals"`, preventing cross-tenant leakage at the schema boundary.
2. **Row-Level Attribution (`_tenant_id`, `_scan_id`)**:
   - Every extracted row carries `_tenant_id` and `_scan_id`, enabling safe scan-level deletion (`DELETE FROM "<dataset_name>"."deals" WHERE _scan_id = :scan_id`) without touching other scans or tenants.
3. **Credential Protection**:
   - `auth.accessToken` is encrypted via Fernet (`PBKDF2HMAC` + `SHA512`) before insertion into `jobs.config` and decrypted only in memory during `_execute_scan()`.
4. **Data Lifecycle & Retention**:
   - `POST /api/v1/maintenance/cleanup` removes expired jobs (`CLEANUP_DAYS`), and `DELETE /api/v1/scan/{scan_id}/remove` removes a scan's extracted rows and metadata.

---

## 📊 Common Verification Queries

```sql
-- Verify extracted deal count and totals by stage
SELECT
    dealstage,
    COUNT(*)        AS deal_count,
    SUM(amount)     AS total_amount,
    MIN(closedate)  AS earliest_close,
    MAX(closedate)  AS latest_close
FROM hubspot_deals_tenant_001.deals
GROUP BY dealstage
ORDER BY total_amount DESC;

-- Verify ETL metadata fields
SELECT id, dealname, amount, dealstage, _extracted_at, _scan_id, _tenant_id
FROM hubspot_deals_tenant_001.deals
ORDER BY amount ASC;
```
