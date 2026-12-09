#!/usr/bin/env python3
"""
Live Docker & HubSpot Deals Extraction Verification Script (Task 3.4).

Usage:
    python scripts/verify_live_extraction.py \
        --token pat-na1-xxxx \
        --org-id <hubspot-portal-id> \
        --base-url http://localhost:5200

Outputs verification artifacts to test-results/live-extraction-report.json.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import time
import urllib.error
import urllib.request


def _http_json(url: str, method: str = "GET", payload: dict = None):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        body = err.read().decode("utf-8")
        try:
            return err.code, json.loads(body)
        except ValueError:
            return err.code, {"raw": body}


def main():
    parser = argparse.ArgumentParser(description="Verify live HubSpot Deals ETL service")
    parser.add_argument("--token", required=True, help="HubSpot Private App access token")
    parser.add_argument("--org-id", default="hubspot-portal-001", help="HubSpot Portal / Organization ID")
    parser.add_argument("--base-url", default="http://localhost:5200", help="Service base URL")
    parser.add_argument("--scan-id", default=f"hubspot-deals-live-{int(time.time())}", help="Scan ID")
    args = parser.parse_args()

    base = args.base_url.rstrip("/")
    report = {
        "verified_at": datetime.now(timezone.utc).isoformat(),
        "base_url": base,
        "scan_id": args.scan_id,
        "organization_id": args.org_id,
    }

    # 1. Health Check
    health_code, health_body = _http_json(f"{base}/health")
    report["health_check"] = {"status_code": health_code, "body": health_body}
    if health_code != 200:
        print(f"Health check failed: {health_code} {health_body}")
        sys.exit(1)
    print(f"[OK] Health check passed: {health_body.get('status')}")

    # 2. Swagger UI Check
    with urllib.request.urlopen(f"{base}/docs/", timeout=15) as doc_resp:
        report["swagger_docs"] = {"status_code": doc_resp.status}
        print(f"[OK] Swagger UI accessible at {base}/docs/ (HTTP {doc_resp.status})")

    # 3. Start Scan
    start_code, start_body = _http_json(
        f"{base}/api/v1/scan/start",
        method="POST",
        payload={
            "config": {
                "scanId": args.scan_id,
                "organizationId": args.org_id,
                "type": ["deal"],
                "auth": {"accessToken": args.token},
                "filters": {"includeArchived": False, "checkpointInterval": 1},
            }
        },
    )
    report["scan_start"] = {"status_code": start_code, "body": start_body}
    if start_code != 202:
        print(f"Failed to start scan: {start_code} {start_body}")
        sys.exit(1)
    print(f"[OK] Scan started: {args.scan_id}")

    # 4. Poll Status
    final_status = None
    for _ in range(60):
        st_code, st_body = _http_json(f"{base}/api/v1/scan/{args.scan_id}/status")
        final_status = st_body.get("data", {})
        status = final_status.get("status")
        print(f"    Status: {status} (records: {final_status.get('recordsExtracted')})")
        if status in ("completed", "failed", "cancelled"):
            break
        time.sleep(2)

    report["scan_status"] = final_status
    if not final_status or final_status.get("status") != "completed":
        print(f"Scan did not complete cleanly: {final_status}")
        sys.exit(1)

    # 5. Retrieve Results
    _, tables_body = _http_json(f"{base}/api/v1/results/{args.scan_id}/tables")
    _, deals_body = _http_json(f"{base}/api/v1/results/{args.scan_id}/result?tableName=deals&limit=100")
    records = deals_body.get("data", {}).get("records", [])
    report["tables"] = tables_body.get("data")
    report["extracted_deals_count"] = len(records)
    report["extracted_deals"] = [
        {
            "id": r.get("id"),
            "dealname": r.get("dealname"),
            "amount": r.get("amount"),
            "dealstage": r.get("dealstage"),
            "closedate": r.get("closedate"),
            "_scan_id": r.get("_scan_id"),
            "_tenant_id": r.get("_tenant_id"),
        }
        for r in records
    ]

    out_dir = Path(__file__).resolve().parent.parent / "test-results"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / "live-extraction-report.json"
    out_file.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"[OK] Extracted {len(records)} deals. Report saved to {out_file}")


if __name__ == "__main__":
    main()
