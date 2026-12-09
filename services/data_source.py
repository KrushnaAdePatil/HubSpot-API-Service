"""
DLT data source for extracting HubSpot CRM Deals with cursor pagination,
checkpointing, pause/cancel support, data normalization, and tenant metadata.
"""
from datetime import datetime, timezone
import os
from typing import Any, Callable, Dict, Iterator, List, Optional

import dlt

from loki_logger import get_logger
from .hubspot_api_service import (
    DEFAULT_DEAL_PROPERTIES,
    HubSpotAPIService,
    HubSpotAuthenticationError,
)


FLOAT_DEAL_FIELDS = {
    "amount",
    "hs_forecast_amount",
    "hs_closed_amount",
    "hs_closed_amount_in_home_currency",
    "amount_in_home_currency",
    "hs_acv",
    "hs_arr",
    "hs_mrr",
    "hs_tcv",
    "hs_projected_amount",
    "hs_deal_stage_probability",
    "hs_forecast_probability",
}

INT_DEAL_FIELDS = {
    "days_to_close",
    "num_associated_contacts",
    "num_notes",
    "num_contacted_notes",
}

BOOL_DEAL_FIELDS = {
    "hs_is_closed",
    "hs_is_closed_won",
    "hs_is_closed_lost",
}

DATETIME_DEAL_FIELDS = {
    "closedate",
    "createdate",
    "hs_lastmodifieddate",
    "hs_closed_won_date",
    "hubspot_owner_assigneddate",
    "notes_last_updated",
    "notes_last_contacted",
    "notes_next_activity_date",
}


def _parse_float(value: Any) -> Optional[float]:
    """Convert HubSpot numeric string/number into float, returning None if empty."""
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _parse_int(value: Any) -> Optional[int]:
    """Convert HubSpot integer string/number into int, returning None if empty."""
    if value is None or value == "":
        return None
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def _parse_bool(value: Any) -> Optional[bool]:
    """Convert HubSpot boolean string ('true'/'false') into bool."""
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return value
    normalized = str(value).strip().lower()
    if normalized in {"true", "1", "yes"}:
        return True
    if normalized in {"false", "0", "no"}:
        return False
    return None


def _parse_datetime(value: Any) -> Optional[str]:
    """Normalize HubSpot ISO-8601 or epoch-ms timestamps into UTC ISO-8601 strings."""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    raw = str(value).strip()
    if not raw:
        return None
    # Handle millisecond epoch timestamps occasionally returned by HubSpot
    if raw.isdigit():
        try:
            ms = int(raw)
            dt = datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc)
            return dt.isoformat()
        except (ValueError, OSError):
            return raw
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except ValueError:
        return raw


def transform_deal_record(
    deal: Dict[str, Any],
    scan_id: str,
    organization_id: str,
    page_number: int,
    selected_properties: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """
    Transform a raw HubSpot CRM v3 deal object into a typed flat record
    matching the PostgreSQL deals schema, including ETL metadata.
    """
    deal_id = str(deal.get("id") or deal.get("properties", {}).get("hs_object_id") or "")
    raw_props: Dict[str, Any] = deal.get("properties") or {}

    if selected_properties:
        prop_keys = set(selected_properties) | {"dealname", "amount", "dealstage", "closedate"}
        props_to_process = {k: raw_props.get(k) for k in prop_keys if k in raw_props}
    else:
        props_to_process = raw_props

    record: Dict[str, Any] = {
        "id": deal_id,
        "created_at": _parse_datetime(deal.get("createdAt")),
        "updated_at": _parse_datetime(deal.get("updatedAt")),
        "archived": bool(deal.get("archived", False)),
    }

    for key, val in props_to_process.items():
        if key in FLOAT_DEAL_FIELDS:
            record[key] = _parse_float(val)
        elif key in INT_DEAL_FIELDS:
            record[key] = _parse_int(val)
        elif key in BOOL_DEAL_FIELDS:
            record[key] = _parse_bool(val)
        elif key in DATETIME_DEAL_FIELDS:
            record[key] = _parse_datetime(val)
        else:
            record[key] = None if val == "" else val

    # Preserve complete raw properties JSON for custom field access
    record["raw_properties"] = raw_props

    # Add mandatory ETL metadata fields
    record.update(
        {
            "_extracted_at": datetime.now(timezone.utc).isoformat(),
            "_scan_id": scan_id,
            "_tenant_id": organization_id,
            "_page_number": page_number,
            "_source_service": "hubspot_deals",
        }
    )
    return record


def _matches_date_range(record: Dict[str, Any], date_range: Optional[Dict[str, Any]]) -> bool:
    """Apply optional YYYY-MM-DD dateRange filter against createdate/closedate."""
    if not date_range:
        return True
    start_str = date_range.get("startDate")
    end_str = date_range.get("endDate")
    if not start_str and not end_str:
        return True

    candidate_str = record.get("createdate") or record.get("created_at") or record.get("closedate")
    if not candidate_str:
        return True

    try:
        candidate_dt = datetime.fromisoformat(str(candidate_str).replace("Z", "+00:00"))
        candidate_date = candidate_dt.date()
        if start_str:
            start_date = datetime.strptime(start_str, "%Y-%m-%d").date()
            if candidate_date < start_date:
                return False
        if end_str:
            end_date = datetime.strptime(end_str, "%Y-%m-%d").date()
            if candidate_date > end_date:
                return False
        return True
    except ValueError:
        return True


def create_data_source(
    job_config: Dict[str, Any],
    auth_config: Dict[str, Any],
    filters: Dict[str, Any],
    checkpoint_callback: Optional[Callable] = None,
    check_cancel_callback: Optional[Callable] = None,
    check_pause_callback: Optional[Callable] = None,
    resume_from: Optional[Dict[str, Any]] = None,
    api_service: Optional[HubSpotAPIService] = None,
):
    """
    Create DLT source resources for HubSpot Deals extraction with cursor
    pagination, checkpointing every N pages, and data transformation.
    """
    logger = get_logger(__name__)
    hubspot_service = api_service or HubSpotAPIService()

    access_token = auth_config.get("accessToken")
    if not access_token:
        raise ValueError("Missing required auth parameter: accessToken")

    organization_id = job_config.get("organizationId")
    if not organization_id:
        raise ValueError("Missing required job configuration: organizationId")

    scan_id = filters.get("scan_id") or job_config.get("scanId") or "unknown"

    # Validate credentials early before starting DLT pipeline execution
    if not hubspot_service.validate_credentials(access_token):
        raise HubSpotAuthenticationError(
            "Invalid HubSpot access token or missing required 'crm.objects.deals.read' scope",
            status_code=401,
            category="INVALID_AUTHENTICATION",
        )

    logger.info(
        "Initialized HubSpot Deals DLT data source",
        extra={
            "operation": "create_data_source",
            "scan_id": scan_id,
            "organization_id": organization_id,
            "resuming": resume_from is not None,
        },
    )

    @dlt.resource(name="deals", write_disposition="merge", primary_key="id")
    def get_deals() -> Iterator[Dict[str, Any]]:
        """Extract HubSpot deals using cursor pagination and checkpointing."""
        if resume_from:
            after_cursor = resume_from.get("cursor")
            page_count = resume_from.get("page_number", 0)
            total_records = resume_from.get("records_processed", 0)
            logger.info(
                "Resuming HubSpot deals extraction from checkpoint",
                extra={
                    "operation": "deals_extraction",
                    "scan_id": scan_id,
                    "resume_page": page_count + 1,
                    "records_processed": total_records,
                    "has_cursor": after_cursor is not None,
                },
            )
        else:
            after_cursor = None
            page_count = 0
            total_records = 0
            logger.info(
                "Starting fresh HubSpot deals extraction",
                extra={"operation": "deals_extraction", "scan_id": scan_id},
            )

        batch_size = max(1, min(int(filters.get("batchSize", 100)), 100))
        checkpoint_interval = max(
            1,
            int(
                filters.get("checkpointInterval")
                or filters.get("checkpoint_interval")
                or os.environ.get("CHECKPOINT_INTERVAL_PAGES", 5)
            ),
        )
        include_archived = bool(filters.get("includeArchived", False))
        custom_properties = filters.get("properties") or []
        date_range = filters.get("dateRange") or filters.get("date_range")

        # Discover portal deal properties so custom properties are safely included
        properties_to_fetch = list(dict.fromkeys(DEFAULT_DEAL_PROPERTIES + list(custom_properties)))
        try:
            props_resp = hubspot_service.get_deal_properties(access_token)
            portal_prop_names = {p["name"] for p in props_resp.get("results", []) if "name" in p}
            if portal_prop_names:
                valid_properties = [p for p in properties_to_fetch if p in portal_prop_names]
                if valid_properties:
                    properties_to_fetch = valid_properties
        except Exception as prop_err:
            logger.warning(
                "Could not fetch portal deal property schema; using default property list",
                extra={"operation": "deals_extraction", "scan_id": scan_id, "error": str(prop_err)},
            )

        while page_count < 10000:  # Safety upper bound
            try:
                if check_cancel_callback and check_cancel_callback(scan_id):
                    logger.info(
                        "Deals extraction cancelled by user",
                        extra={
                            "operation": "deals_extraction",
                            "scan_id": scan_id,
                            "page_number": page_count,
                            "total_records": total_records,
                        },
                    )
                    if checkpoint_callback:
                        checkpoint_callback(
                            scan_id,
                            {
                                "phase": "deals_cancelled",
                                "records_processed": total_records,
                                "cursor": after_cursor,
                                "page_number": page_count,
                                "batch_size": batch_size,
                                "checkpoint_data": {
                                    "cancellation_reason": "user_requested",
                                    "cancelled_at_page": page_count,
                                    "service": "hubspot_deals",
                                },
                            },
                        )
                    break

                if check_pause_callback and check_pause_callback(scan_id):
                    logger.info(
                        "Deals extraction paused by user",
                        extra={
                            "operation": "deals_extraction",
                            "scan_id": scan_id,
                            "page_number": page_count,
                            "total_records": total_records,
                        },
                    )
                    if checkpoint_callback:
                        checkpoint_callback(
                            scan_id,
                            {
                                "phase": "deals_paused",
                                "records_processed": total_records,
                                "cursor": after_cursor,
                                "page_number": page_count,
                                "batch_size": batch_size,
                                "checkpoint_data": {
                                    "pause_reason": "user_requested",
                                    "paused_at_page": page_count,
                                    "paused_at": datetime.now(timezone.utc).isoformat(),
                                    "service": "hubspot_deals",
                                },
                            },
                        )
                    break

                data = hubspot_service.get_deals(
                    access_token=access_token,
                    limit=batch_size,
                    after=after_cursor,
                    properties=properties_to_fetch,
                    archived=include_archived,
                )

                deals = data.get("results", [])
                next_cursor = data.get("paging", {}).get("next", {}).get("after")

                page_records = 0
                for deal in deals:
                    if check_pause_callback and check_pause_callback(scan_id):
                        if checkpoint_callback:
                            checkpoint_callback(
                                scan_id,
                                {
                                    "phase": "deals_paused_mid_page",
                                    "records_processed": total_records + page_records,
                                    "cursor": after_cursor,
                                    "page_number": page_count,
                                    "batch_size": batch_size,
                                    "checkpoint_data": {
                                        "pause_reason": "user_requested_mid_page",
                                        "paused_at_page": page_count,
                                        "records_completed_in_page": page_records,
                                        "service": "hubspot_deals",
                                    },
                                },
                            )
                        return

                    transformed = transform_deal_record(
                        deal=deal,
                        scan_id=scan_id,
                        organization_id=organization_id,
                        page_number=page_count + 1,
                        selected_properties=custom_properties if custom_properties else None,
                    )

                    if _matches_date_range(transformed, date_range):
                        yield transformed
                        page_records += 1

                total_records += page_records
                page_count += 1

                # Save periodic checkpoint every N pages
                if checkpoint_callback and page_count % checkpoint_interval == 0:
                    try:
                        checkpoint_callback(
                            scan_id,
                            {
                                "phase": "deals",
                                "records_processed": total_records,
                                "cursor": next_cursor,
                                "page_number": page_count,
                                "batch_size": batch_size,
                                "checkpoint_data": {
                                    "pages_processed": page_count,
                                    "last_page_deals": page_records,
                                    "service": "hubspot_deals",
                                },
                            },
                        )
                        logger.info(
                            "Checkpoint saved during HubSpot deals extraction",
                            extra={
                                "operation": "deals_checkpoint",
                                "scan_id": scan_id,
                                "page_number": page_count,
                                "total_records": total_records,
                            },
                        )
                    except Exception as cp_err:
                        logger.warning(
                            "Failed to persist periodic checkpoint",
                            extra={"scan_id": scan_id, "error": str(cp_err)},
                        )

                if next_cursor:
                    after_cursor = next_cursor
                else:
                    if checkpoint_callback:
                        try:
                            checkpoint_callback(
                                scan_id,
                                {
                                    "phase": "deals_completed",
                                    "records_processed": total_records,
                                    "cursor": None,
                                    "page_number": page_count,
                                    "batch_size": batch_size,
                                    "checkpoint_data": {
                                        "completion_status": "success",
                                        "total_pages": page_count,
                                        "final_total": total_records,
                                        "service": "hubspot_deals",
                                    },
                                },
                            )
                        except Exception as cp_err:
                            logger.warning(
                                "Failed to save final checkpoint",
                                extra={"scan_id": scan_id, "error": str(cp_err)},
                            )

                    logger.info(
                        "HubSpot deals extraction completed",
                        extra={
                            "operation": "deals_extraction",
                            "scan_id": scan_id,
                            "total_deals": total_records,
                            "total_pages": page_count,
                        },
                    )
                    break

            except Exception as exc:
                logger.error(
                    "Error during HubSpot deals extraction page",
                    extra={
                        "operation": "deals_extraction",
                        "scan_id": scan_id,
                        "page_number": page_count + 1,
                        "error": str(exc),
                    },
                    exc_info=True,
                )
                if checkpoint_callback:
                    try:
                        checkpoint_callback(
                            scan_id,
                            {
                                "phase": "deals_error",
                                "records_processed": total_records,
                                "cursor": after_cursor,
                                "page_number": page_count,
                                "batch_size": batch_size,
                                "checkpoint_data": {
                                    "error": str(exc),
                                    "error_page": page_count + 1,
                                    "recovery_cursor": after_cursor,
                                    "service": "hubspot_deals",
                                },
                            },
                        )
                    except Exception:
                        pass
                raise

    @dlt.resource(name="deal_properties", write_disposition="replace", primary_key="id")
    def get_deal_properties() -> Iterator[Dict[str, Any]]:
        """Extract HubSpot deal property schema definitions."""
        try:
            props_data = hubspot_service.get_deal_properties(access_token)
            extracted_at = datetime.now(timezone.utc).isoformat()
            for prop in props_data.get("results", []):
                prop_name = prop.get("name")
                if not prop_name:
                    continue
                yield {
                    "id": prop_name,
                    "name": prop_name,
                    "label": prop.get("label"),
                    "type": prop.get("type"),
                    "field_type": prop.get("fieldType"),
                    "description": prop.get("description"),
                    "group_name": prop.get("groupName"),
                    "_extracted_at": extracted_at,
                    "_scan_id": scan_id,
                    "_tenant_id": organization_id,
                }
        except Exception as exc:
            logger.warning(
                "Skipping deal_properties resource due to error",
                extra={"operation": "deal_properties_extraction", "scan_id": scan_id, "error": str(exc)},
            )

    return [get_deals, get_deal_properties]
