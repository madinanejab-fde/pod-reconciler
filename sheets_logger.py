import json
import os
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from dotenv import load_dotenv

load_dotenv()

SHEET_TAB_DEFAULT = "POD_to_Invoice"

HEADERS = [
    "timestamp_utc",
    "event_type",
    "order_id",
    "customer_name",
    "pod_file",
    "status",
    "invoice_id",
    "final_amount",
    "invoice_link",
    "notes",
]


def _build_invoice_hyperlink(invoice_id: Optional[str], invoice_url_or_path: Optional[str]) -> str:
    if not invoice_id and not invoice_url_or_path:
        return ""

    base_url = os.getenv("INVOICE_BASE_URL", "").strip().rstrip("/")
    target = (invoice_url_or_path or "").strip()

    if target.startswith("http://") or target.startswith("https://"):
        url = target
    elif target and base_url:
        rel = target.lstrip("/")
        if not rel.startswith("invoices/") and Path(rel).parent == Path("."):
            rel = f"invoices/{rel}"
        url = f"{base_url}/{urllib.parse.quote(rel)}"
    elif invoice_id and base_url:
        url = f"{base_url}/invoices/{urllib.parse.quote(f'{invoice_id}.pdf')}"
    else:
        return target

    label = f"View {invoice_id}" if invoice_id else "Open Invoice"
    safe_url = url.replace('"', "%22")
    safe_label = label.replace('"', "'")
    return f'=HYPERLINK("{safe_url}", "{safe_label}")'


def post_to_sheets(
    event_type: str,
    order_id: str = "",
    customer_name: str = "",
    pod_file: str = "",
    status: str = "",
    invoice_id: str = "",
    final_amount: Any = "",
    invoice_url_or_path: str = "",
    notes: str = "",
    tab: str = SHEET_TAB_DEFAULT,
) -> bool:
    webhook_url = os.getenv("SHEETS_WEBHOOK_URL", "").strip()
    if not webhook_url:
        return False

    row = [
        datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        event_type,
        order_id or "",
        customer_name or "",
        Path(pod_file).name if pod_file else "",
        status or "",
        invoice_id or "",
        final_amount if final_amount is not None else "",
        _build_invoice_hyperlink(invoice_id, invoice_url_or_path),
        notes or "",
    ]

    payload = json.dumps({
        "tab": tab,
        "headers": HEADERS,
        "row": row,
    }).encode("utf-8")

    req = urllib.request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            return resp.status in (200, 201) and '"ok":true' in body.replace(" ", "").lower()
    except Exception as exc:
        print(f"[sheets_logger] Warning: failed to log to Google Sheets: {exc}")
        return False
