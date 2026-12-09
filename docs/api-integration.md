# HubSpot Deals ETL Service - HubSpot CRM API v3 Integration Guide

This document describes the HubSpot CRM API v3 endpoints, authentication mechanism, query parameters, response structures, deal properties, rate limits, and error handling strategies used by the `hubspot-deals-etl` (`hubspot_deals`) DLT extraction service.

---

## 📋 Overview

The `hubspot_deals` service integrates with HubSpot CRM API v3 to extract deal records, deal metadata, and deal property definitions from HubSpot portals with cursor-based pagination, rate-limit compliance, and multi-tenant isolation.

### ✅ Required Endpoints (Essential)

| API Endpoint | HTTP Method | Purpose | Version | Required Scope | Usage |
|---|---|---|---|---|---|
| `/crm/v3/objects/deals` | `GET` | List and paginate deals with properties | v3 | `crm.objects.deals.read` | **Required** |
| `/crm/v3/properties/deals` | `GET` | Retrieve deal property schema & validate token | v3 | `crm.objects.deals.read` | **Required** |

### 🔧 Optional / Auxiliary Endpoints

| API Endpoint | HTTP Method | Purpose | Version | Required Scope | Usage |
|---|---|---|---|---|---|
| `/crm/v3/objects/deals/{dealId}` | `GET` | Fetch single deal details by ID | v3 | `crm.objects.deals.read` | Optional |
| `/crm/v3/objects/deals/search` | `POST` | Filter deals by date range or stage | v3 | `crm.objects.deals.read` | Optional |
| `/crm/v4/objects/deals/{dealId}/associations/{toObjectType}` | `GET` | Retrieve associated contacts/companies | v4 | `crm.objects.deals.read` | Optional |
| `/account-info/v3/details` | `GET` | Retrieve portal ID and account metadata | v3 | Account info | Optional |

---

## 🔐 Authentication Requirements

### HubSpot Private App Access Token (Bearer Authentication)

HubSpot Private Apps authenticate using a Bearer token generated in **Settings → Integrations → Private Apps**. The token is passed per extraction request in `config.auth.accessToken` (never hard-coded or committed to source control) and encrypted at rest in the `jobs` table.

```http
Authorization: Bearer pat-na1-xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
Content-Type: application/json
Accept: application/json
```

### Required Private App Scopes

- **`crm.objects.deals.read`** *(Required)*: Read access to CRM deal records and deal properties.
- **`crm.schemas.deals.read`** *(Optional)*: Read access to custom deal property schema metadata (included with `crm.objects.deals.read` for standard reads).
- **`crm.objects.contacts.read`** / **`crm.objects.companies.read`** *(Optional)*: Only needed if extracting associated contacts or companies.

### Credential Validation

Before or during extraction, the service validates the Private App token by calling:
```http
GET https://api.hubapi.com/crm/v3/objects/deals?limit=1
Authorization: Bearer <accessToken>
```
A `200 OK` confirms valid authentication and `crm.objects.deals.read` scope. `401 Unauthorized` indicates an invalid/revoked token; `403 Forbidden` indicates missing scopes.

---

## 🌐 HubSpot CRM API v3 Endpoints

### 1. List Deals — `GET /crm/v3/objects/deals` ✅ **REQUIRED**

**Purpose**: Retrieve a paginated list of deals and their requested properties.

- **Method**: `GET`
- **Base URL**: `https://api.hubapi.com`
- **Full URL**: `https://api.hubapi.com/crm/v3/objects/deals`

#### Query Parameters

| Parameter | Type | Required | Default | Description |
|---|---|---|---|---|
| `limit` | integer | No | `10` (service uses `100`) | Maximum number of results per page (1–100). |
| `after` | string | No | `None` | Paging cursor token returned by `paging.next.after` from the previous page. |
| `properties` | string (CSV) | No | Default HubSpot props | Comma-separated list of deal property internal names to return (e.g., `dealname,amount,dealstage,closedate`). |
| `propertiesWithHistory` | string (CSV) | No | `None` | Comma-separated properties for which historical value changes should be included. |
| `associations` | string (CSV) | No | `None` | Comma-separated associated object types to include (e.g., `contacts,companies`). |
| `archived` | boolean | No | `false` | Whether to return only archived (`true`) or active (`false`) deals. |

#### Request Example

```http
GET https://api.hubapi.com/crm/v3/objects/deals?limit=100&properties=dealname,amount,dealstage,pipeline,closedate,dealtype,description,createdate,hs_lastmodifieddate,hubspot_owner_id,hs_is_closed,hs_is_closed_won&archived=false
Authorization: Bearer pat-na1-xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
Content-Type: application/json
Accept: application/json
```

#### Response Structure (Sample JSON)

```json
{
  "results": [
    {
      "id": "19482736451",
      "properties": {
        "amount": "25000",
        "closedate": "2026-06-30T18:00:00.000Z",
        "createdate": "2026-05-01T10:15:30.123Z",
        "dealname": "Enterprise Analytics Platform - Mid-Market",
        "dealstage": "presentationscheduled",
        "dealtype": "newbusiness",
        "description": "Annual platform license for 150 seats with onboarding package.",
        "hs_is_closed": "false",
        "hs_is_closed_won": "false",
        "hs_lastmodifieddate": "2026-05-10T14:22:11.456Z",
        "hs_object_id": "19482736451",
        "hubspot_owner_id": "72839104",
        "pipeline": "default"
      },
      "createdAt": "2026-05-01T10:15:30.123Z",
      "updatedAt": "2026-05-10T14:22:11.456Z",
      "archived": false
    },
    {
      "id": "19482736452",
      "properties": {
        "amount": "100000",
        "closedate": "2026-05-20T12:00:00.000Z",
        "createdate": "2026-04-12T09:00:00.000Z",
        "dealname": "Global Data Warehouse Expansion",
        "dealstage": "closedwon",
        "dealtype": "existingbusiness",
        "description": "Multi-year expansion agreement signed by procurement.",
        "hs_is_closed": "true",
        "hs_is_closed_won": "true",
        "hs_lastmodifieddate": "2026-05-20T12:05:00.000Z",
        "hs_object_id": "19482736452",
        "hubspot_owner_id": "72839104",
        "pipeline": "default"
      },
      "createdAt": "2026-04-12T09:00:00.000Z",
      "updatedAt": "2026-05-20T12:05:00.000Z",
      "archived": false
    }
  ],
  "paging": {
    "next": {
      "after": "19482736452",
      "link": "https://api.hubapi.com/crm/v3/objects/deals?limit=100&after=19482736452"
    }
  }
}
```

When there are no further pages, the `paging` key is omitted from the JSON response.

---

### 2. List Deal Properties — `GET /crm/v3/properties/deals`

**Purpose**: Discover all standard and custom deal property definitions in the target HubSpot portal.

```http
GET https://api.hubapi.com/crm/v3/properties/deals
Authorization: Bearer pat-na1-xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
Accept: application/json
```

#### Sample Response

```json
{
  "results": [
    {
      "name": "dealname",
      "label": "Deal Name",
      "type": "string",
      "fieldType": "text",
      "description": "The name given to this deal.",
      "groupName": "dealinformation",
      "options": []
    },
    {
      "name": "amount",
      "label": "Amount",
      "type": "number",
      "fieldType": "number",
      "description": "The total value of the deal.",
      "groupName": "dealinformation",
      "options": []
    },
    {
      "name": "dealstage",
      "label": "Deal Stage",
      "type": "enumeration",
      "fieldType": "select",
      "description": "The stage of the deal in its pipeline.",
      "groupName": "dealinformation"
    }
  ]
}
```

---

### 3. Search Deals (Incremental / Date Filtering) — `POST /crm/v3/objects/deals/search` 🔧 Optional

**Purpose**: Query deals filtered by `hs_lastmodifieddate`, `createdate`, `closedate`, or `dealstage` (max 10,000 results per search query).

```json
POST https://api.hubapi.com/crm/v3/objects/deals/search
{
  "filterGroups": [
    {
      "filters": [
        {
          "propertyName": "hs_lastmodifieddate",
          "operator": "GTE",
          "value": "2026-01-01T00:00:00.000Z"
        }
      ]
    }
  ],
  "properties": ["dealname", "amount", "dealstage", "closedate"],
  "limit": 100
}
```

---

## 📦 Complete HubSpot Deal Properties Reference

Below are the standard HubSpot CRM Deal properties available through `/crm/v3/objects/deals` and `/crm/v3/properties/deals`:

### Core Deal Information
| Property Internal Name | Label | Type | Description |
|---|---|---|---|
| `hs_object_id` | Record ID | `number` | Unique HubSpot CRM ID for the deal |
| `dealname` | Deal Name | `string` | Name of the deal |
| `description` | Deal Description | `string` | Detailed summary of the deal |
| `amount` | Amount | `number` | Total monetary value of the deal in portal currency |
| `deal_currency_code` | Currency | `enumeration` | ISO currency code (e.g., `USD`, `EUR`) |
| `dealstage` | Deal Stage | `enumeration` | Current stage ID (`appointmentscheduled`, `qualifiedtobuy`, `presentationscheduled`, `decisionmakerboughtin`, `contractsent`, `closedwon`, `closedlost`, or custom stage ID) |
| `pipeline` | Pipeline | `enumeration` | Sales pipeline ID (default is `default`) |
| `dealtype` | Deal Type | `enumeration` | `newbusiness` or `existingbusiness` |
| `closedate` | Close Date | `datetime` | Expected or actual close date |
| `createdate` | Create Date | `datetime` | Timestamp when the deal was created |
| `hs_lastmodifieddate` | Last Modified Date | `datetime` | Timestamp of last property modification |
| `hubspot_owner_id` | Deal Owner | `enumeration` | HubSpot user ID of the deal owner |
| `hubspot_owner_assigneddate` | Owner Assigned Date | `datetime` | Timestamp when the current owner was assigned |
| `hubspot_team_id` | HubSpot Team | `enumeration` | Team ID of the deal owner |

### Forecast, Probability & Revenue Properties
| Property Internal Name | Label | Type | Description |
|---|---|---|---|
| `hs_deal_stage_probability` | Deal Probability | `number` | Win probability (0.0 to 1.0) derived from stage |
| `hs_forecast_amount` | Forecast Amount | `number` | Weighted amount (`amount * probability`) |
| `hs_forecast_category` | Forecast Category | `enumeration` | Forecast bucket (`omit`, `pipeline`, `bestcase`, `commit`, `closedwon`) |
| `hs_forecast_probability` | Forecast Probability | `number` | Manual or stage forecast probability |
| `hs_manual_forecast_category` | Manual Forecast Category | `enumeration` | Manually overridden forecast category |
| `hs_closed_amount` | Closed Amount | `number` | Final closed deal amount |
| `hs_closed_amount_in_home_currency` | Closed Amount (Company Currency) | `number` | Closed amount converted to portal home currency |
| `amount_in_home_currency` | Amount in Company Currency | `number` | Deal amount converted to portal home currency |
| `hs_acv` | Annual Contract Value (ACV) | `number` | Annualized value of recurring revenue |
| `hs_arr` | Annual Recurring Revenue (ARR) | `number` | Annual recurring revenue |
| `hs_mrr` | Monthly Recurring Revenue (MRR) | `number` | Monthly recurring revenue |
| `hs_tcv` | Total Contract Value (TCV) | `number` | Total contract value over full term |
| `hs_projected_amount` | Weighted Amount | `number` | Amount weighted by stage probability |
| `hs_projected_amount_in_home_currency` | Weighted Amount in Company Currency | `number` | Weighted amount in portal home currency |

### Lifecycle, Status & Activity Properties
| Property Internal Name | Label | Type | Description |
|---|---|---|---|
| `hs_is_closed` | Is Closed | `bool` | `true` if deal is in a closed-won or closed-lost stage |
| `hs_is_closed_won` | Is Closed Won | `bool` | `true` if deal is closed won |
| `hs_is_closed_lost` | Is Closed Lost | `bool` | `true` if deal is closed lost |
| `hs_closed_won_date` | Closed Won Date | `datetime` | Timestamp when deal moved to closed-won |
| `closed_lost_reason` | Closed Lost Reason | `string` | Reason captured when deal is closed lost |
| `closed_won_reason` | Closed Won Reason | `string` | Reason captured when deal is closed won |
| `days_to_close` | Days to Close | `number` | Days elapsed between `createdate` and `closedate` |
| `hs_days_to_close_raw` | Days to Close (Raw) | `number` | Exact fractional days to close |
| `hs_priority` | Priority | `enumeration` | Deal priority (`low`, `medium`, `high`) |
| `hs_next_step` | Next Step | `string` | Planned next action on the deal |
| `num_associated_contacts` | Number of Associated Contacts | `number` | Count of associated contacts |
| `num_notes` | Number of Sales Activities | `number` | Count of logged engagements |
| `num_contacted_notes` | Number of Times Contacted | `number` | Count of outbound touches |
| `notes_last_updated` | Last Activity Date | `datetime` | Timestamp of most recent engagement |
| `notes_last_contacted` | Last Contacted | `datetime` | Timestamp of most recent contact attempt |
| `notes_next_activity_date` | Next Activity Date | `datetime` | Scheduled timestamp of next engagement |
| `hs_created_by_user_id` | Created by User ID | `number` | User ID that created the deal |
| `hs_updated_by_user_id` | Updated by User ID | `number` | User ID that last updated the deal |
| `hs_all_owner_ids` | All Owner IDs | `enumeration` | All owner IDs across owner properties |
| `hs_all_team_ids` | All Team IDs | `enumeration` | All team IDs across owner properties |
| `hs_merged_object_ids` | Merged Record IDs | `string` | IDs of deals merged into this deal |

### Attribution & Marketing Analytics Properties
| Property Internal Name | Label | Type | Description |
|---|---|---|---|
| `hs_analytics_source` | Original Source | `enumeration` | Original traffic source of associated contacts |
| `hs_analytics_source_data_1` | Original Source Drill-Down 1 | `string` | Additional source detail |
| `hs_analytics_source_data_2` | Original Source Drill-Down 2 | `string` | Additional source detail |
| `hs_analytics_latest_source` | Latest Source | `enumeration` | Most recent traffic source |
| `hs_campaign` | Campaign | `string` | Associated HubSpot marketing campaign |

---

## ⚡ Rate Limits & Error Handling

### HubSpot API Rate Limits (Private Apps)

| Tier / Limit Type | Limit | Notes |
|---|---|---|
| **Burst Limit (Private Apps)** | **150 requests per 10 seconds** (Starter/Pro/Enterprise) | Free/Developer portals may enforce 100 requests per 10 seconds; our service defaults to **150 req / 10s** sliding window throttling |
| **Daily Limit** | 250,000 – 1,000,000+ requests/day | Tier-dependent; monitored via response headers |
| **Search API Limit** | 5 requests per second | Applies only to `/crm/v3/objects/deals/search` |

#### Rate-Limit Response Headers Monitored
- `X-HubSpot-RateLimit-Max`: Maximum allowed requests per 10-second interval (e.g., `150`)
- `X-HubSpot-RateLimit-Remaining`: Remaining requests in the current 10-second window
- `X-HubSpot-RateLimit-Interval-Milliseconds`: Window length in milliseconds (`10000`)
- `X-HubSpot-RateLimit-Daily`: Daily quota
- `X-HubSpot-RateLimit-Daily-Remaining`: Remaining daily quota

#### Service Throttling & Retry Strategy
1. **Proactive Sliding-Window Limiter**: `HubSpotAPIService` tracks request timestamps within a 10-second rolling window and pauses smoothly before hitting 150 requests/10s.
2. **Header-Aware Backoff**: If `X-HubSpot-RateLimit-Remaining` drops below `5`, the client logs a warning and introduces a brief cooldown.
3. **429 Retry Handling**: On `HTTP 429`, the service respects `Retry-After` or `X-HubSpot-RateLimit-Interval-Milliseconds` (plus jitter) and retries up to `HUBSPOT_RETRY_ATTEMPTS` (default `3`, configurable) with exponential backoff.

---

### Common HubSpot API Error Responses

| HTTP Status | Category / Meaning | Sample Response / Cause | Service Handling |
|---|---|---|---|
| `400 Bad Request` | `VALIDATION_ERROR` | Invalid property name, malformed `after` cursor, or `limit > 100` | Raise `HubSpotValidationError` immediately (no retry) and mark scan failed with clear message |
| `401 Unauthorized` | `INVALID_AUTHENTICATION` | Expired, malformed, or revoked Private App token | Raise `HubSpotAuthenticationError` immediately (no retry) |
| `403 Forbidden` | `MISSING_SCOPES` | Private App lacks `crm.objects.deals.read` scope | Raise `HubSpotPermissionError` immediately (no retry) |
| `404 Not Found` | `OBJECT_NOT_FOUND` | Requested deal ID does not exist | Return `None` for single-deal lookups or raise `HubSpotNotFoundError` |
| `429 Too Many Requests` | `RATE_LIMIT` | Exceeded 150 req/10s burst or daily quota | Wait `Retry-After` / exponential backoff and retry |
| `500 / 502 / 503 / 504` | Transient Server Error | Temporary HubSpot upstream error or gateway timeout | Exponential backoff retry up to `HUBSPOT_RETRY_ATTEMPTS` |

#### Sample HubSpot Error Payload
```json
{
  "status": "error",
  "message": "Authentication credentials not found. This API supports both API Key and OAuth 2.0 authentication and both are missing.",
  "correlationId": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "category": "INVALID_AUTHENTICATION"
}
```

---

## 🧪 Quick Verification Commands

```bash
# 1. Verify Private App Token & Deals Scope
curl -s -H "Authorization: Bearer $HUBSPOT_ACCESS_TOKEN" \
  "https://api.hubapi.com/crm/v3/objects/deals?limit=5&properties=dealname,amount,dealstage,closedate"

# 2. Fetch Deal Property Definitions
curl -s -H "Authorization: Bearer $HUBSPOT_ACCESS_TOKEN" \
  "https://api.hubapi.com/crm/v3/properties/deals"
```

---

## 📞 Support Resources

- [HubSpot CRM Deals API v3 Documentation](https://developers.hubspot.com/docs/api/crm/deals)
- [HubSpot Private Apps Authentication](https://developers.hubspot.com/docs/api/private-apps)
- [HubSpot API Usage & Rate Limits](https://developers.hubspot.com/docs/api/usage-details)
