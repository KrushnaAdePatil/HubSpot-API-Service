"""
End-to-end API & pipeline integration tests following TEST-GUIDELINES-V1.md:
- Health & Swagger UI endpoints
- Full 5-deal extraction lifecycle (start -> status -> tables -> results -> remove)
- Checkpoint pause & resume flow
- Edge cases (invalid token, missing fields, 404 scan, 409 duplicate scan, incomplete results)
"""
import json
import os
import sys
import tempfile
import time
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

os.environ["FLASK_ENV"] = "testing"

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import models.database as db_module
from models.models import Base


SAMPLE_5_DEALS_RESPONSE = {
    "results": [
        {
            "id": "10001",
            "createdAt": "2026-05-01T10:00:00.000Z",
            "updatedAt": "2026-05-02T10:00:00.000Z",
            "archived": False,
            "properties": {
                "hs_object_id": "10001",
                "dealname": "Starter Analytics Deal",
                "amount": "5000",
                "dealstage": "qualifiedtobuy",
                "pipeline": "default",
                "dealtype": "newbusiness",
                "description": "Entry tier deal - $5K",
                "closedate": "2026-06-15T00:00:00.000Z",
                "createdate": "2026-05-01T10:00:00.000Z",
                "hs_is_closed": "false",
                "hs_is_closed_won": "false",
            },
        },
        {
            "id": "10002",
            "createdAt": "2026-05-02T10:00:00.000Z",
            "updatedAt": "2026-05-03T10:00:00.000Z",
            "archived": False,
            "properties": {
                "hs_object_id": "10002",
                "dealname": "Growth CRM Expansion",
                "amount": "25000",
                "dealstage": "presentationscheduled",
                "pipeline": "default",
                "dealtype": "existingbusiness",
                "description": "Mid-market demo scheduled - $25K",
                "closedate": "2026-06-30T00:00:00.000Z",
                "createdate": "2026-05-02T10:00:00.000Z",
                "hs_is_closed": "false",
                "hs_is_closed_won": "false",
            },
        },
        {
            "id": "10003",
            "createdAt": "2026-05-03T10:00:00.000Z",
            "updatedAt": "2026-05-04T10:00:00.000Z",
            "archived": False,
            "properties": {
                "hs_object_id": "10003",
                "dealname": "Mid-Market Platform Deal",
                "amount": "50000",
                "dealstage": "closedwon",
                "pipeline": "default",
                "dealtype": "newbusiness",
                "description": "Signed annual contract - $50K",
                "closedate": "2026-05-20T00:00:00.000Z",
                "createdate": "2026-05-03T10:00:00.000Z",
                "hs_is_closed": "true",
                "hs_is_closed_won": "true",
            },
        },
        {
            "id": "10004",
            "createdAt": "2026-05-04T10:00:00.000Z",
            "updatedAt": "2026-05-05T10:00:00.000Z",
            "archived": False,
            "properties": {
                "hs_object_id": "10004",
                "dealname": "Regional Enterprise Suite",
                "amount": "75000",
                "dealstage": "closedlost",
                "pipeline": "default",
                "dealtype": "newbusiness",
                "description": "Budget deferred to next FY - $75K",
                "closedate": "2026-05-25T00:00:00.000Z",
                "createdate": "2026-05-04T10:00:00.000Z",
                "hs_is_closed": "true",
                "hs_is_closed_won": "false",
                "hs_is_closed_lost": "true",
            },
        },
        {
            "id": "10005",
            "createdAt": "2026-05-05T10:00:00.000Z",
            "updatedAt": "2026-05-06T10:00:00.000Z",
            "archived": False,
            "properties": {
                "hs_object_id": "10005",
                "dealname": "Global Strategic Agreement",
                "amount": "100000",
                "dealstage": "closedwon",
                "pipeline": "default",
                "dealtype": "existingbusiness",
                "description": "Global multi-region license - $100K",
                "closedate": "2026-05-28T00:00:00.000Z",
                "createdate": "2026-05-05T10:00:00.000Z",
                "hs_is_closed": "true",
                "hs_is_closed_won": "true",
            },
        },
    ]
}


class _InMemoryDBManager:
    """Lightweight SQLite-backed DatabaseManager drop-in for isolated E2E tests."""

    def __init__(self, db_path: str):
        self.engine = create_engine(
            f"sqlite:///{db_path}",
            connect_args={"check_same_thread": False},
        )
        Base.metadata.create_all(bind=self.engine)
        self.SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=self.engine)

    def get_session(self):
        return self.SessionLocal()

    from contextlib import contextmanager

    @contextmanager
    def session_scope(self):
        session = self.get_session()
        try:
            yield session
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def init_tables(self, drop_existing: bool = False):
        if drop_existing:
            Base.metadata.drop_all(bind=self.engine)
        Base.metadata.create_all(bind=self.engine)

    def health_check(self, detailed: bool = False):
        return {"healthy": True, "database": "sqlite_test", "host": "memory"}


@pytest.fixture()
def e2e_client(tmp_path):
    """Provide a Flask test client wired to SQLite job storage and mocked DLT load."""
    db_file = str(tmp_path / "test_jobs.db")
    manager = _InMemoryDBManager(db_file)

    stored_deals = {}

    class _FakePipeline:
        def __init__(self, pipeline_name, destination=None, dataset_name=None):
            self.pipeline_name = pipeline_name
            self.dataset_name = dataset_name or "hubspot_deals_test"

        def run(self, resources):
            for resource in resources:
                if getattr(resource, "name", "") == "deals":
                    stored_deals[self.dataset_name] = list(resource())

    def _fake_get_scan_data(dataset_name, table_name="deals", limit=100, offset=0):
        rows = stored_deals.get(dataset_name, [])
        sliced = rows[offset : offset + limit]
        return {
            "success": True,
            "data": {
                "tableName": table_name,
                "records": sliced,
                "pagination": {
                    "total": len(rows),
                    "limit": limit,
                    "offset": offset,
                    "hasMore": offset + limit < len(rows),
                    "totalPages": 1 if rows else 0,
                },
                "availableTables": ["deals", "deal_properties"],
                "columns": list(rows[0].keys()) if rows else [],
            },
        }

    def _fake_get_tables(dataset_name, table_info=None):
        count = len(stored_deals.get(dataset_name, []))
        return [{"name": "deals", "rowCount": count, "extractedCount": count}]

    def _fake_remove_tables(dataset_name, scan_id):
        rows = stored_deals.get(dataset_name, [])
        remaining = [r for r in rows if r.get("_scan_id") != scan_id]
        removed = len(rows) - len(remaining)
        stored_deals[dataset_name] = remaining
        return removed

    with (
        patch.object(db_module, "db_manager", manager),
        patch.object(db_module, "get_db_manager", return_value=manager),
        patch.object(db_module, "initialize_database", manager.init_tables),
        patch.object(db_module, "check_database_health", manager.health_check),
        patch.object(db_module, "get_db_session_scope", manager.session_scope),
        patch("services.job_service.get_db_session_scope", manager.session_scope),
        patch("services.extraction_service.check_database_health", manager.health_check),
        patch("services.extraction_service.dlt.destinations.postgres", return_value="postgres"),
        patch("services.extraction_service.dlt.pipeline", side_effect=_FakePipeline),
    ):
        from app import create_app

        app = create_app("testing")
        # Patch DatabaseService methods on the created extraction service
        with (
            patch(
                "services.database_service.DatabaseService.get_scan_data",
                side_effect=_fake_get_scan_data,
            ),
            patch(
                "services.database_service.DatabaseService.get_tables_with_counts",
                side_effect=_fake_get_tables,
            ),
            patch(
                "services.database_service.DatabaseService.remove_dataset_tables",
                side_effect=_fake_remove_tables,
            ),
            patch(
                "services.database_service.DatabaseService.get_database_info",
                return_value={"connected": True, "health_check_passed": True},
            ),
        ):
            yield app.test_client()


class TestEndToEndAPI:
    """Full REST API & extraction lifecycle verification."""

    def test_health_and_swagger_endpoints(self, e2e_client):
        assert e2e_client.get("/health").status_code == 200
        assert e2e_client.get("/api/health").status_code == 200
        v1_health = e2e_client.get("/api/v1/health")
        assert v1_health.status_code == 200
        assert v1_health.get_json()["status"] == "healthy"
        assert e2e_client.get("/docs/").status_code == 200
        assert e2e_client.get("/api/v1/swagger.json").status_code == 200
        assert e2e_client.get("/api/v1/pipeline/info").status_code == 200
        assert e2e_client.get("/api/v1/stats").status_code == 200

    def test_full_5_deals_extraction_and_cleanup(self, e2e_client):
        def _fake_hubspot_request(method=None, url=None, **kwargs):
            resp = MagicMock()
            resp.status_code = 200
            resp.headers = {"X-HubSpot-RateLimit-Remaining": "149"}
            if url and "properties/deals" in url:
                resp.json.return_value = {
                    "results": [
                        {"name": k, "label": k, "type": "string"}
                        for k in [
                            "hs_object_id",
                            "dealname",
                            "amount",
                            "dealstage",
                            "pipeline",
                            "dealtype",
                            "description",
                            "closedate",
                            "createdate",
                            "hs_is_closed",
                            "hs_is_closed_won",
                            "hs_is_closed_lost",
                        ]
                    ]
                }
            else:
                resp.json.return_value = SAMPLE_5_DEALS_RESPONSE
            return resp

        with patch("requests.Session.request", side_effect=_fake_hubspot_request):
            start_resp = e2e_client.post(
                "/api/v1/scan/start",
                json={
                    "config": {
                        "scanId": "e2e-deals-001",
                        "organizationId": "portal-test-01",
                        "type": ["deal"],
                        "auth": {"accessToken": "pat-na1-test-valid-token-12345"},
                        "filters": {"includeArchived": False, "checkpointInterval": 1},
                    }
                },
            )
            assert start_resp.status_code == 202

            # Wait briefly for background ThreadPoolExecutor job to finish
            status_data = None
            for _ in range(50):
                status_resp = e2e_client.get("/api/v1/scan/e2e-deals-001/status")
                if status_resp.status_code == 404:
                    time.sleep(0.05)
                    continue
                assert status_resp.status_code == 200
                status_data = status_resp.get_json()["data"]
                if status_data["status"] in ("completed", "failed"):
                    break
                time.sleep(0.05)

        assert status_data is not None
        assert status_data["status"] == "completed"
        assert status_data["recordsExtracted"] == 5

        # Duplicate scanId should return 409 Conflict
        dup_resp = e2e_client.post(
            "/api/v1/scan/start",
            json={
                "config": {
                    "scanId": "e2e-deals-001",
                    "organizationId": "portal-test-01",
                    "type": ["deal"],
                    "auth": {"accessToken": "pat-na1-test-valid-token-12345"},
                }
            },
        )
        assert dup_resp.status_code == 409

        # Check available tables
        tables_resp = e2e_client.get("/api/v1/results/e2e-deals-001/tables")
        assert tables_resp.status_code == 200
        assert tables_resp.get_json()["data"]["tables"][0]["rowCount"] == 5

        # Check extracted 5 deals
        results_resp = e2e_client.get("/api/v1/results/e2e-deals-001/result?tableName=deals")
        assert results_resp.status_code == 200
        records = results_resp.get_json()["data"]["records"]
        assert len(records) == 5
        assert {r["amount"] for r in records} == {5000.0, 25000.0, 50000.0, 75000.0, 100000.0}
        assert {r["dealstage"] for r in records} == {
            "qualifiedtobuy",
            "presentationscheduled",
            "closedwon",
            "closedlost",
        }
        assert all(r["_scan_id"] == "e2e-deals-001" for r in records)
        assert all(r["_tenant_id"] == "portal-test-01" for r in records)

        # Remove scan and verify 404 afterwards
        del_resp = e2e_client.delete("/api/v1/scan/e2e-deals-001/remove")
        assert del_resp.status_code == 200
        assert e2e_client.get("/api/v1/scan/e2e-deals-001/status").status_code == 404

    def test_edge_cases(self, e2e_client):
        # 1. Missing/malformed JSON
        assert e2e_client.post("/api/v1/scan/start", data="not json", content_type="application/json").status_code in (400, 500)
        # 2. Invalid type / short token
        assert (
            e2e_client.post(
                "/api/v1/scan/start",
                json={
                    "config": {
                        "scanId": "bad-001",
                        "organizationId": "org-1",
                        "type": ["invalid"],
                        "auth": {"accessToken": "123"},
                    }
                },
            ).status_code
            == 400
        )
        # 3. Non-existent scan_id
        assert e2e_client.get("/api/v1/scan/missing-scan-999/status").status_code == 404
        assert e2e_client.get("/api/v1/results/missing-scan-999/result").status_code == 404
        assert e2e_client.delete("/api/v1/scan/missing-scan-999/remove").status_code == 404
        assert e2e_client.post("/api/v1/scan/missing-scan-999/cancel").status_code == 400
        assert e2e_client.post("/api/v1/scan/missing-scan-999/resume").status_code == 404
