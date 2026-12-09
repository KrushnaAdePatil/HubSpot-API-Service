# Test Results & Verification Artifacts

## 1. Automated Unit & E2E Tests
- **Pytest Report**: [`pytest-report.txt`](pytest-report.txt)
- **Result**: **11/11 tests passed** (`tests/test_hubspot_deals_etl.py` + `tests/test_api_e2e.py`).

## 2. Live Docker & HubSpot Extraction Verification
- **Live Extraction Report**: [`live-extraction-report.json`](live-extraction-report.json)
- **Database Verification Output**: [`db-verification.txt`](db-verification.txt)
- **Portal / Organization ID**: `248299191` (`DEVELOPER_TEST`, `app-na2.hubspot.com`)
- **Latest Live Scan ID**: `hubspot-deals-live-005`
- **Status**: `completed` (`recordsExtracted: 5`)
- **Health Check (`GET /health`)**: HTTP `200` (`status: "healthy"`, PostgreSQL `healthy: true`)
- **Swagger UI (`GET /docs/`)**: HTTP `200`
- **Paginated Checkpoint Verification (`hubspot-deals-paginated-003`, `batchSize=2`, `checkpointInterval=1`)**: Saved cursor checkpoints across pages 1 (`recordsProcessed: 2`, `cursor: 379974964978`), 2 (`recordsProcessed: 4`, `cursor: 379976395458`), and 3 (`recordsProcessed: 5`, `deals_completed`).

## 3. Extracted HubSpot Test Deals (Verified in PostgreSQL `hubspot_deals_248299191.deals`)

| # | Deal Name | Deal Stage | Amount | Deal Type | HubSpot Deal ID | Verified in PostgreSQL? |
|---|---|---|---|---|---|---|
| 1 | `Starter Analytics Package` | `qualifiedtobuy` | `$5,000` | `newbusiness` | `379974964977` | [x] |
| 2 | `Mid-Market CRM Expansion` | `presentationscheduled` | `$25,000` | `existingbusiness` | `379977753321` | [x] |
| 3 | `Enterprise ETL Suite` | `closedwon` | `$50,000` | `newbusiness` | `379976395457` | [x] |
| 4 | `Regional Data Warehouse Deal` | `closedlost` | `$75,000` | `newbusiness` | `379974965958` | [x] |
| 5 | `Global Strategic Platform License` | `closedwon` | `$100,000` | `existingbusiness` | `379795433148` | [x] |
