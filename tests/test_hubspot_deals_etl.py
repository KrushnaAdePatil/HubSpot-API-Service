"""
Automated unit & integration tests for HubSpot Deals ETL Service.
Covers HubSpotAPIService (auth, pagination, 429 rate-limit retries, errors),
DLT data_source (transformations, cursor pagination, checkpointing, resume),
and Marshmallow request validation schemas.
"""
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from marshmallow import ValidationError

# Ensure project root is on sys.path
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from api.schemas import validate_scan_request
from services.data_source import create_data_source, transform_deal_record
from services.hubspot_api_service import (
    HubSpotAPIService,
    HubSpotAuthenticationError,
    HubSpotPermissionError,
    HubSpotValidationError,
)


def _mock_response(status_code=200, json_data=None, headers=None, text=""):
    resp = MagicMock()
    resp.status_code = status_code
    resp.headers = headers or {}
    resp.text = text
    if json_data is not None:
        resp.json.return_value = json_data
    else:
        resp.json.side_effect = ValueError("No JSON")
    return resp


class TestHubSpotAPIService:
    """Tests for services/hubspot_api_service.py."""

    def test_get_deals_with_pagination_params(self):
        service = HubSpotAPIService(base_url="https://api.hubapi.com", retry_delay=0)
        sample_payload = {
            "results": [
                {
                    "id": "101",
                    "properties": {
                        "dealname": "Deal A",
                        "amount": "5000",
                        "dealstage": "qualifiedtobuy",
                    },
                    "createdAt": "2026-05-01T10:00:00.000Z",
                    "updatedAt": "2026-05-02T10:00:00.000Z",
                    "archived": False,
                }
            ],
            "paging": {"next": {"after": "cursor-page-2"}},
        }
        with patch.object(
            service.session, "request", return_value=_mock_response(200, sample_payload)
        ) as mock_req:
            result = service.get_deals(
                access_token="pat-na1-test-token-123456",
                limit=50,
                after="cursor-page-1",
                properties=["dealname", "amount"],
                archived=False,
            )

        assert len(result["results"]) == 1
        assert result["paging"]["next"]["after"] == "cursor-page-2"
        call_kwargs = mock_req.call_args.kwargs
        assert call_kwargs["params"]["limit"] == 50
        assert call_kwargs["params"]["after"] == "cursor-page-1"
        assert call_kwargs["params"]["properties"] == "dealname,amount"
        assert call_kwargs["params"]["archived"] == "false"
        assert call_kwargs["headers"]["Authorization"] == "Bearer pat-na1-test-token-123456"

    def test_rate_limit_429_retries_and_succeeds(self):
        service = HubSpotAPIService(retry_attempts=2, retry_delay=0)
        rate_limited = _mock_response(
            429,
            {"status": "error", "message": "Rate limit exceeded", "category": "RATE_LIMIT"},
            headers={"Retry-After": "0.01"},
        )
        ok_resp = _mock_response(200, {"results": [], "paging": {}})

        with patch.object(service.session, "request", side_effect=[rate_limited, ok_resp]) as mock_req:
            with patch("services.hubspot_api_service.time.sleep") as mock_sleep:
                data = service.get_deals(access_token="pat-na1-test-token-123456")

        assert data == {"results": [], "paging": {}}
        assert mock_req.call_count == 2
        mock_sleep.assert_called()

    def test_error_mapping_401_403_400(self):
        service = HubSpotAPIService(retry_attempts=1, retry_delay=0)

        with patch.object(
            service.session,
            "request",
            return_value=_mock_response(401, {"message": "Invalid token", "category": "INVALID_AUTHENTICATION"}),
        ):
            with pytest.raises(HubSpotAuthenticationError):
                service.get_deals("bad-token-123456")

        with patch.object(
            service.session,
            "request",
            return_value=_mock_response(403, {"message": "Missing scopes", "category": "MISSING_SCOPES"}),
        ):
            with pytest.raises(HubSpotPermissionError):
                service.get_deals("pat-na1-no-scope-123456")

        with patch.object(
            service.session,
            "request",
            return_value=_mock_response(400, {"message": "Bad property", "category": "VALIDATION_ERROR"}),
        ):
            with pytest.raises(HubSpotValidationError):
                service.get_deals("pat-na1-valid-token-123456")

    def test_validate_credentials(self):
        service = HubSpotAPIService()
        with patch.object(service.session, "request", return_value=_mock_response(200, {"results": []})):
            assert service.validate_credentials("pat-na1-valid-token-123456") is True

        with patch.object(
            service.session,
            "request",
            return_value=_mock_response(401, {"message": "Unauthorized"}),
        ):
            assert service.validate_credentials("invalid-token-123456") is False


class TestHubSpotDealsDataSource:
    """Tests for services/data_source.py transformations, pagination, and checkpointing."""

    def test_transform_deal_record_types_and_metadata(self):
        raw_deal = {
            "id": "5001",
            "createdAt": "2026-05-01T08:00:00.000Z",
            "updatedAt": "2026-05-10T12:30:00.000Z",
            "archived": False,
            "properties": {
                "dealname": "Starter Package",
                "amount": "5000",
                "dealstage": "qualifiedtobuy",
                "dealtype": "newbusiness",
                "description": "5K starter deal",
                "closedate": "2026-06-15T00:00:00.000Z",
                "createdate": "2026-05-01T08:00:00.000Z",
                "hs_is_closed": "false",
                "hs_is_closed_won": "false",
                "days_to_close": "45",
            },
        }
        transformed = transform_deal_record(
            deal=raw_deal,
            scan_id="scan-001",
            organization_id="portal-99",
            page_number=1,
        )

        assert transformed["id"] == "5001"
        assert transformed["dealname"] == "Starter Package"
        assert transformed["amount"] == 5000.0
        assert isinstance(transformed["amount"], float)
        assert transformed["hs_is_closed"] is False
        assert transformed["hs_is_closed_won"] is False
        assert transformed["days_to_close"] == 45
        assert transformed["closedate"].startswith("2026-06-15T00:00:00")
        assert transformed["_scan_id"] == "scan-001"
        assert transformed["_tenant_id"] == "portal-99"
        assert transformed["_page_number"] == 1
        assert transformed["_source_service"] == "hubspot_deals"
        assert "_extracted_at" in transformed

    def test_pagination_and_checkpoint_every_n_pages_and_resume(self):
        mock_api = MagicMock(spec=HubSpotAPIService)
        mock_api.validate_credentials.return_value = True
        mock_api.get_deal_properties.return_value = {
            "results": [{"name": "dealname"}, {"name": "amount"}, {"name": "dealstage"}]
        }

        page1 = {
            "results": [
                {"id": "1", "properties": {"dealname": "D1", "amount": "5000", "dealstage": "qualifiedtobuy"}},
                {"id": "2", "properties": {"dealname": "D2", "amount": "25000", "dealstage": "presentationscheduled"}},
            ],
            "paging": {"next": {"after": "cur-2"}},
        }
        page2 = {
            "results": [
                {"id": "3", "properties": {"dealname": "D3", "amount": "50000", "dealstage": "closedwon"}},
                {"id": "4", "properties": {"dealname": "D4", "amount": "75000", "dealstage": "closedlost"}},
                {"id": "5", "properties": {"dealname": "D5", "amount": "100000", "dealstage": "closedwon"}},
            ],
        }
        mock_api.get_deals.side_effect = [page1, page2]

        checkpoints = []

        def cp_callback(job_id, cp_data):
            checkpoints.append((job_id, cp_data))

        resources = create_data_source(
            job_config={"scanId": "scan-cp-01", "organizationId": "portal-1"},
            auth_config={"accessToken": "pat-na1-valid-token-123456"},
            filters={"scan_id": "scan-cp-01", "checkpointInterval": 1},
            checkpoint_callback=cp_callback,
            api_service=mock_api,
        )

        deals_resource = resources[0]
        records = list(deals_resource())

        assert len(records) == 5
        assert [r["amount"] for r in records] == [5000.0, 25000.0, 50000.0, 75000.0, 100000.0]
        # Page 1 checkpoint + Page 2 periodic checkpoint + final completion checkpoint
        assert len(checkpoints) >= 2
        assert checkpoints[0][1]["cursor"] == "cur-2"
        assert checkpoints[-1][1]["phase"] == "deals_completed"
        assert checkpoints[-1][1]["records_processed"] == 5

        # Now test resuming from checkpoint cursor 'cur-2'
        mock_api.get_deals.side_effect = [page2]
        resumed_resources = create_data_source(
            job_config={"scanId": "scan-cp-01", "organizationId": "portal-1"},
            auth_config={"accessToken": "pat-na1-valid-token-123456"},
            filters={"scan_id": "scan-cp-01", "checkpointInterval": 1},
            resume_from={"cursor": "cur-2", "page_number": 1, "records_processed": 2},
            api_service=mock_api,
        )
        resumed_records = list(resumed_resources[0]())
        assert [r["id"] for r in resumed_records] == ["3", "4", "5"]
        mock_api.get_deals.assert_called_with(
            access_token="pat-na1-valid-token-123456",
            limit=100,
            after="cur-2",
            properties=["dealname", "amount", "dealstage"],
            archived=False,
        )


class TestSchemas:
    """Tests for Marshmallow request validation."""

    def test_valid_deal_scan_request(self):
        validated = validate_scan_request(
            {
                "config": {
                    "scanId": "hubspot-deals-test-001",
                    "organizationId": "portal-001",
                    "type": ["deal"],
                    "auth": {"accessToken": "pat-na1-1234567890"},
                    "filters": {"includeArchived": False, "checkpointInterval": 5},
                }
            }
        )
        assert validated["scanId"] == "hubspot-deals-test-001"
        assert validated["type"] == ["deal"]

    def test_invalid_scan_request_rejected(self):
        with pytest.raises(ValidationError):
            validate_scan_request(
                {
                    "config": {
                        "scanId": "bad scan id!",
                        "organizationId": "portal-001",
                        "type": ["user"],
                        "auth": {"accessToken": "short"},
                    }
                }
            )
