"""
HubSpot CRM API v3 client service for extracting Deals data.
Handles Bearer token authentication, cursor pagination, sliding-window rate
limiting (150 requests / 10 seconds), retries, and structured logging.
"""
from collections import deque
from datetime import datetime, timezone
import threading
import time
from typing import Any, Dict, List, Optional

import requests

from config import Config
from loki_logger import get_logger, log_api_call


class HubSpotAPIError(Exception):
    """Base exception for HubSpot API errors."""

    def __init__(
        self,
        message: str,
        status_code: Optional[int] = None,
        category: Optional[str] = None,
        correlation_id: Optional[str] = None,
    ):
        super().__init__(message)
        self.status_code = status_code
        self.category = category
        self.correlation_id = correlation_id


class HubSpotAuthenticationError(HubSpotAPIError):
    """Raised when HubSpot access token is missing, invalid, or expired (401)."""


class HubSpotPermissionError(HubSpotAPIError):
    """Raised when Private App lacks required CRM deals scopes (403)."""


class HubSpotValidationError(HubSpotAPIError):
    """Raised when request parameters or query fields are invalid (400)."""


class HubSpotNotFoundError(HubSpotAPIError):
    """Raised when a requested HubSpot CRM resource is not found (404)."""


class HubSpotRateLimitError(HubSpotAPIError):
    """Raised when HubSpot API rate limit retries are exhausted (429)."""


DEFAULT_DEAL_PROPERTIES: List[str] = [
    "hs_object_id",
    "dealname",
    "amount",
    "dealstage",
    "pipeline",
    "dealtype",
    "description",
    "closedate",
    "createdate",
    "hs_lastmodifieddate",
    "hubspot_owner_id",
    "deal_currency_code",
    "hs_deal_stage_probability",
    "hs_forecast_amount",
    "hs_forecast_category",
    "hs_forecast_probability",
    "hs_closed_amount",
    "hs_closed_amount_in_home_currency",
    "amount_in_home_currency",
    "hs_acv",
    "hs_arr",
    "hs_mrr",
    "hs_tcv",
    "hs_projected_amount",
    "hs_is_closed",
    "hs_is_closed_won",
    "hs_is_closed_lost",
    "hs_closed_won_date",
    "closed_lost_reason",
    "closed_won_reason",
    "days_to_close",
    "hs_priority",
    "hs_next_step",
    "num_associated_contacts",
    "num_notes",
    "notes_last_updated",
]


class HubSpotAPIService:
    """Service for interacting with HubSpot CRM API v3 for Deals extraction."""

    def __init__(
        self,
        base_url: Optional[str] = None,
        timeout: Optional[int] = None,
        rate_limit: Optional[int] = None,
        rate_limit_window: Optional[int] = None,
        retry_attempts: Optional[int] = None,
        retry_delay: Optional[int] = None,
        test_delay_seconds: float = 0.0,
    ):
        self.base_url = (base_url or Config.HUBSPOT_API_BASE_URL).rstrip("/")
        self.timeout = timeout if timeout is not None else Config.HUBSPOT_API_TIMEOUT
        self.rate_limit = rate_limit if rate_limit is not None else Config.HUBSPOT_API_RATE_LIMIT
        self.rate_limit_window = (
            rate_limit_window
            if rate_limit_window is not None
            else Config.HUBSPOT_RATE_LIMIT_WINDOW
        )
        self.retry_attempts = (
            retry_attempts if retry_attempts is not None else Config.HUBSPOT_RETRY_ATTEMPTS
        )
        self.retry_delay = retry_delay if retry_delay is not None else Config.HUBSPOT_RETRY_DELAY
        self.test_delay_seconds = test_delay_seconds

        self.logger = get_logger(__name__)
        self.session = requests.Session()
        self.session.headers.update(
            {
                "Content-Type": "application/json",
                "Accept": "application/json",
                "User-Agent": "HubSpot-Deals-DLT-Service/1.0",
            }
        )

        # Sliding-window rate limit tracking (HubSpot default: 150 requests / 10 seconds)
        self._rate_lock = threading.Lock()
        self._request_timestamps: deque = deque()

        self.logger.debug(
            "HubSpotAPIService initialized",
            extra={
                "operation": "hubspot_api_init",
                "base_url": self.base_url,
                "timeout": self.timeout,
                "rate_limit": self.rate_limit,
                "rate_limit_window": self.rate_limit_window,
            },
        )

    def set_access_token(self, token: str) -> None:
        """Validate and store Bearer access token on the HTTP session."""
        if not token or not isinstance(token, str) or not token.strip():
            raise HubSpotAuthenticationError(
                "HubSpot access token is required and cannot be empty",
                status_code=401,
                category="INVALID_AUTHENTICATION",
            )
        self.session.headers.update({"Authorization": f"Bearer {token.strip()}"})
        self.logger.debug("HubSpot access token configured", extra={"operation": "token_set"})

    def _build_headers(self, access_token: str) -> Dict[str, str]:
        """Build per-request authentication headers without mutating shared state unnecessarily."""
        if not access_token or not isinstance(access_token, str) or not access_token.strip():
            raise HubSpotAuthenticationError(
                "HubSpot access token is required and cannot be empty",
                status_code=401,
                category="INVALID_AUTHENTICATION",
            )
        return {
            "Authorization": f"Bearer {access_token.strip()}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

    def _enforce_rate_limit(self) -> None:
        """Enforce sliding-window rate limit (150 requests per 10 seconds by default)."""
        if self.rate_limit <= 0 or self.rate_limit_window <= 0:
            return

        with self._rate_lock:
            now = time.monotonic()
            cutoff = now - self.rate_limit_window
            while self._request_timestamps and self._request_timestamps[0] < cutoff:
                self._request_timestamps.popleft()

            if len(self._request_timestamps) >= self.rate_limit:
                oldest = self._request_timestamps[0]
                sleep_seconds = max(0.05, (oldest + self.rate_limit_window) - now)
                self.logger.warning(
                    "Proactive HubSpot rate limit throttle engaged",
                    extra={
                        "operation": "rate_limit_throttle",
                        "sleep_seconds": round(sleep_seconds, 3),
                        "window_requests": len(self._request_timestamps),
                        "rate_limit": self.rate_limit,
                    },
                )
                time.sleep(sleep_seconds)
                now = time.monotonic()
                cutoff = now - self.rate_limit_window
                while self._request_timestamps and self._request_timestamps[0] < cutoff:
                    self._request_timestamps.popleft()

            self._request_timestamps.append(time.monotonic())

    def _parse_error_payload(self, response: requests.Response) -> Dict[str, Any]:
        """Safely extract structured HubSpot error details from a response."""
        try:
            payload = response.json()
            if isinstance(payload, dict):
                return payload
        except ValueError:
            pass
        return {"message": response.text or f"HTTP {response.status_code}"}

    def _raise_for_hubspot_error(self, response: requests.Response) -> None:
        """Translate HTTP error responses into typed HubSpot exceptions."""
        payload = self._parse_error_payload(response)
        message = payload.get("message") or f"HubSpot API returned HTTP {response.status_code}"
        category = payload.get("category")
        correlation_id = payload.get("correlationId")
        status = response.status_code

        if status == 400:
            raise HubSpotValidationError(message, status, category, correlation_id)
        if status == 401:
            raise HubSpotAuthenticationError(message, status, category, correlation_id)
        if status == 403:
            raise HubSpotPermissionError(message, status, category, correlation_id)
        if status == 404:
            raise HubSpotNotFoundError(message, status, category, correlation_id)
        if status == 429:
            raise HubSpotRateLimitError(message, status, category, correlation_id)
        raise HubSpotAPIError(message, status, category, correlation_id)

    def _get_retry_after_seconds(self, response: requests.Response, attempt: int) -> float:
        """Compute wait duration from HubSpot rate-limit headers or exponential backoff."""
        retry_after = response.headers.get("Retry-After")
        if retry_after:
            try:
                return max(0.5, float(retry_after))
            except ValueError:
                pass

        interval_ms = response.headers.get("X-HubSpot-RateLimit-Interval-Milliseconds")
        if interval_ms:
            try:
                return max(0.5, float(interval_ms) / 1000.0)
            except ValueError:
                pass

        return float(self.retry_delay) * (2 ** attempt)

    def _request(
        self,
        method: str,
        endpoint: str,
        access_token: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
        operation_name: str = "hubspot_request",
    ) -> Dict[str, Any]:
        """Execute an HTTP request against HubSpot CRM API with rate limiting and retries."""
        url = f"{self.base_url}{endpoint}"
        headers = self._build_headers(access_token)
        max_attempts = max(1, self.retry_attempts + 1)

        for attempt in range(max_attempts):
            self._enforce_rate_limit()
            start_time = datetime.now(timezone.utc)

            try:
                if self.test_delay_seconds > 0:
                    time.sleep(self.test_delay_seconds)

                response = self.session.request(
                    method=method,
                    url=url,
                    headers=headers,
                    params=params,
                    json=json_body,
                    timeout=self.timeout,
                )
                duration_ms = round(
                    (datetime.now(timezone.utc) - start_time).total_seconds() * 1000, 2
                )

                remaining = response.headers.get("X-HubSpot-RateLimit-Remaining")
                if remaining is not None:
                    try:
                        if int(remaining) < 5:
                            self.logger.warning(
                                "HubSpot rate limit headroom low",
                                extra={
                                    "operation": operation_name,
                                    "rate_limit_remaining": int(remaining),
                                },
                            )
                    except ValueError:
                        pass

                # Retry on 429 rate limit and transient 5xx responses
                if response.status_code == 429 or response.status_code >= 500:
                    if attempt < max_attempts - 1:
                        wait_seconds = self._get_retry_after_seconds(response, attempt)
                        self.logger.warning(
                            "Transient HubSpot API error, retrying",
                            extra={
                                "operation": operation_name,
                                "status_code": response.status_code,
                                "attempt": attempt + 1,
                                "wait_seconds": wait_seconds,
                            },
                        )
                        time.sleep(wait_seconds)
                        continue
                    self._raise_for_hubspot_error(response)

                if response.status_code >= 400:
                    log_api_call(
                        self.logger,
                        operation_name,
                        method=method,
                        status_code=response.status_code,
                        duration_ms=duration_ms,
                    )
                    self._raise_for_hubspot_error(response)

                log_api_call(
                    self.logger,
                    operation_name,
                    method=method,
                    status_code=response.status_code,
                    duration_ms=duration_ms,
                )
                return response.json()

            except (HubSpotAuthenticationError, HubSpotPermissionError, HubSpotValidationError, HubSpotNotFoundError):
                raise
            except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as exc:
                duration_ms = round(
                    (datetime.now(timezone.utc) - start_time).total_seconds() * 1000, 2
                )
                if attempt < max_attempts - 1:
                    wait_seconds = float(self.retry_delay) * (2 ** attempt)
                    self.logger.warning(
                        "HubSpot request network/timeout error, retrying",
                        extra={
                            "operation": operation_name,
                            "attempt": attempt + 1,
                            "wait_seconds": wait_seconds,
                            "error": str(exc),
                        },
                    )
                    time.sleep(wait_seconds)
                    continue
                self.logger.error(
                    "HubSpot API request failed after retries",
                    extra={
                        "operation": operation_name,
                        "duration_ms": duration_ms,
                        "error": str(exc),
                    },
                    exc_info=True,
                )
                raise HubSpotAPIError(f"Network error contacting HubSpot API: {exc}") from exc
            except requests.exceptions.RequestException as exc:
                self.logger.error(
                    "Unexpected HubSpot HTTP client error",
                    extra={"operation": operation_name, "error": str(exc)},
                    exc_info=True,
                )
                raise HubSpotAPIError(f"HTTP client error: {exc}") from exc

        raise HubSpotAPIError("Exhausted retry attempts contacting HubSpot API")

    def get_deals(
        self,
        access_token: str,
        limit: int = 100,
        after: Optional[str] = None,
        properties: Optional[List[str]] = None,
        archived: bool = False,
        associations: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """
        Fetch a page of deals from HubSpot CRM API v3 (/crm/v3/objects/deals).
        """
        selected_properties = properties if properties else DEFAULT_DEAL_PROPERTIES
        params: Dict[str, Any] = {
            "limit": max(1, min(int(limit), 100)),
            "properties": ",".join(selected_properties),
            "archived": str(bool(archived)).lower(),
        }
        if after:
            params["after"] = after
        if associations:
            params["associations"] = ",".join(associations)

        self.logger.debug(
            "Fetching HubSpot deals page",
            extra={
                "operation": "get_deals",
                "limit": params["limit"],
                "has_cursor": after is not None,
                "archived": archived,
                "property_count": len(selected_properties),
            },
        )

        data = self._request(
            method="GET",
            endpoint=Config.HUBSPOT_DEALS_ENDPOINT,
            access_token=access_token,
            params=params,
            operation_name="hubspot_get_deals",
        )

        deals = data.get("results", [])
        next_cursor = data.get("paging", {}).get("next", {}).get("after")
        self.logger.info(
            "Retrieved HubSpot deals page",
            extra={
                "operation": "get_deals",
                "deals_count": len(deals),
                "has_more": next_cursor is not None,
            },
        )
        return data

    def get_deal_by_id(
        self,
        access_token: str,
        deal_id: str,
        properties: Optional[List[str]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Retrieve a single deal record by ID, returning None if not found."""
        selected_properties = properties if properties else DEFAULT_DEAL_PROPERTIES
        params = {"properties": ",".join(selected_properties)}
        try:
            return self._request(
                method="GET",
                endpoint=f"{Config.HUBSPOT_DEALS_ENDPOINT}/{deal_id}",
                access_token=access_token,
                params=params,
                operation_name="hubspot_get_deal_by_id",
            )
        except HubSpotNotFoundError:
            self.logger.info(
                "Deal not found in HubSpot",
                extra={"operation": "get_deal_by_id", "deal_id": deal_id},
            )
            return None

    def get_deal_properties(self, access_token: str) -> Dict[str, Any]:
        """Retrieve all available HubSpot deal property definitions (/crm/v3/properties/deals)."""
        self.logger.debug("Fetching HubSpot deal properties", extra={"operation": "get_deal_properties"})
        data = self._request(
            method="GET",
            endpoint=Config.HUBSPOT_PROPERTIES_ENDPOINT,
            access_token=access_token,
            operation_name="hubspot_get_deal_properties",
        )
        self.logger.info(
            "Retrieved HubSpot deal properties",
            extra={
                "operation": "get_deal_properties",
                "property_count": len(data.get("results", [])),
            },
        )
        return data

    def validate_credentials(self, access_token: str) -> bool:
        """
        Validate HubSpot Private App access token and crm.objects.deals.read scope
        by issuing a lightweight GET /crm/v3/objects/deals?limit=1 request.
        """
        try:
            self.logger.info(
                "Validating HubSpot Private App credentials",
                extra={"operation": "validate_credentials"},
            )
            self.get_deals(access_token=access_token, limit=1, properties=["dealname"])
            self.logger.info(
                "HubSpot credentials validated successfully",
                extra={"operation": "validate_credentials"},
            )
            return True
        except HubSpotAPIError as exc:
            self.logger.warning(
                "HubSpot credential validation failed",
                extra={
                    "operation": "validate_credentials",
                    "status_code": exc.status_code,
                    "category": exc.category,
                    "error": str(exc),
                },
            )
            return False
        except Exception as exc:
            self.logger.error(
                "Unexpected error during credential validation",
                extra={"operation": "validate_credentials", "error": str(exc)},
                exc_info=True,
            )
            return False

    def validate_token(self, access_token: str) -> bool:
        """Alias for validate_credentials() to maintain template compatibility."""
        return self.validate_credentials(access_token)

    def get_account_info(self, access_token: str) -> Optional[Dict[str, Any]]:
        """Retrieve HubSpot account/portal metadata when permitted."""
        try:
            return self._request(
                method="GET",
                endpoint="/account-info/v3/details",
                access_token=access_token,
                operation_name="hubspot_get_account_info",
            )
        except Exception as exc:
            self.logger.debug(
                "HubSpot account info unavailable",
                extra={"operation": "get_account_info", "error": str(exc)},
            )
            return None

    def get_api_usage(self, access_token: str) -> Optional[Dict[str, Any]]:
        """Inspect HubSpot rate limit headers from a lightweight deals call."""
        try:
            self._enforce_rate_limit()
            url = f"{self.base_url}{Config.HUBSPOT_DEALS_ENDPOINT}"
            response = self.session.get(
                url,
                headers=self._build_headers(access_token),
                params={"limit": 1, "properties": "dealname"},
                timeout=self.timeout,
            )
            if response.status_code == 200:
                header_keys = [
                    "X-HubSpot-RateLimit-Daily",
                    "X-HubSpot-RateLimit-Daily-Remaining",
                    "X-HubSpot-RateLimit-Interval-Milliseconds",
                    "X-HubSpot-RateLimit-Max",
                    "X-HubSpot-RateLimit-Remaining",
                ]
                usage = {k: response.headers[k] for k in header_keys if k in response.headers}
                if usage:
                    usage["timestamp"] = datetime.now(timezone.utc).isoformat()
                    return usage
            return None
        except Exception as exc:
            self.logger.debug(
                "Unable to retrieve HubSpot rate limit usage",
                extra={"operation": "get_api_usage", "error": str(exc)},
            )
            return None

    def test_connection(self, access_token: str) -> Dict[str, Any]:
        """Run a full diagnostic check against HubSpot CRM Deals API."""
        results: Dict[str, Any] = {
            "token_valid": False,
            "api_reachable": False,
            "data_accessible": False,
            "account_info": None,
            "usage_info": None,
            "error": None,
        }
        try:
            is_valid = self.validate_credentials(access_token)
            results["token_valid"] = is_valid
            results["api_reachable"] = is_valid
            results["data_accessible"] = is_valid
            if is_valid:
                results["account_info"] = self.get_account_info(access_token)
                results["usage_info"] = self.get_api_usage(access_token)
        except Exception as exc:
            results["error"] = str(exc)
        return results
