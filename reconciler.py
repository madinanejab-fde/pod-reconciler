import csv
import io
import json
import os
import sqlite3
import subprocess
import sys
import time
import urllib.parse
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import duckdb
from dotenv import load_dotenv
from google import genai
from google.genai import types
from pydantic import BaseModel, Field

from sheets_logger import post_to_sheets

load_dotenv(override=True)

DB_PATH = Path("pod_erp.db")
DUCKDB_PATH = Path("pod_ledger.duckdb")
INCOMING_PODS_DIR = Path("incoming_pods")
INVOICES_DIR = Path("invoices")
ASSETS_DIR = Path("assets")
EVALS_CSV_PATH = Path("evals_log.csv")
INVOICES_CSV_PATH = Path("invoices_log.csv")
ORDERS_SHEET_CSV_URL = os.getenv("ORDERS_SHEET_CSV_URL", "").strip().strip("<>\"'")
INVOICE_BASE_URL = os.getenv("INVOICE_BASE_URL", "").strip().rstrip("/")
SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL", "").strip().strip("<>\"'")
SLACK_BOT_TOKEN = os.getenv("SLACK_BOT_TOKEN", "").strip().strip("[]\"'")
SLACK_CHANNEL_ID = os.getenv("SLACK_CHANNEL_ID", "").strip().strip("[]\"'")


class PodExtraction(BaseModel):
    order_id: str = Field(..., description="Order ID from the POD, e.g. ORD-2001")
    delivered_pallets: int = Field(..., description="Number of pallets delivered")
    detention_hours: float = Field(..., description="Detention or waiting hours reported")
    signature_present: bool = Field(..., description="True if receiver signature is present")
    notes: str = Field(default="", description="Handwritten or manifest notes")


class ClerkAmendment(BaseModel):
    order_id: str = Field(..., description="Order ID referenced by the clerk, e.g. ORD-2002")
    action: Literal["APPROVE", "REJECT"] = Field(
        ..., description="APPROVE to issue invoice with adjustments, REJECT to hold/reject invoice"
    )
    waive_detention: bool = Field(
        default=False, description="True if clerk explicitly waives detention charges"
    )
    override_detention_hours: float | None = Field(
        default=None, description="Explicit detention hours set by clerk, if specified"
    )
    override_delivered_pallets: int | None = Field(
        default=None, description="Explicit delivered pallets count set by clerk, if specified"
    )
    reason_note: str = Field(
        default="", description="Clerk's justification or audit note for the override"
    )


def _clean_url(raw_url: str) -> str:
    cleaned = raw_url.strip().strip("<>\"'")
    if "](" in cleaned:
        cleaned = cleaned.split("](", 1)[1]
    cleaned = cleaned.replace("[", "").replace("]", "")
    if cleaned.endswith(")") and "(" not in cleaned:
        cleaned = cleaned[:-1]
    return cleaned.strip()


def _curl_get_text(url: str, headers: dict[str, str] | None = None, timeout: int = 15) -> str:
    target = _clean_url(url)
    cmd = ["curl", "-sS", "-L", target]
    for k, v in (headers or {}).items():
        cmd.extend(["-H", f"{k}: {v}"])
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if proc.returncode != 0:
        raise RuntimeError(f"curl GET failed ({proc.returncode}): {proc.stderr.strip()}")
    return proc.stdout


def _curl_post_json(
    url: str,
    payload: dict[str, Any],
    headers: dict[str, str] | None = None,
    timeout: int = 15,
) -> tuple[int, str]:
    target = _clean_url(url)
    body = json.dumps(payload)
    cmd = [
        "curl",
        "-sS",
        "-L",
        "-X",
        "POST",
        target,
        "-H",
        "Content-Type: application/json; charset=utf-8",
        "-w",
        "\n%{http_code}",
        "-d",
        body,
    ]
    for k, v in (headers or {}).items():
        cmd.extend(["-H", f"{k}: {v}"])
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if proc.returncode != 0:
        raise RuntimeError(f"curl POST failed ({proc.returncode}): {proc.stderr.strip()}")
    out = proc.stdout
    if "\n" in out:
        resp_body, status_str = out.rsplit("\n", 1)
        try:
            status_code = int(status_str.strip())
        except ValueError:
            status_code = 200
        return status_code, resp_body
    return 200, out


def _format_invoice_link(pdf_path_str: str, invoice_id: str) -> str:
    if not pdf_path_str:
        return ""
    filename = Path(pdf_path_str).name
    if INVOICE_BASE_URL:
        target_url = f"{INVOICE_BASE_URL}/{filename}"
        return f"<{target_url}|View {invoice_id} PDF>"
    return f"`{pdf_path_str}`"


def _post_slack(text: str) -> bool:
    if not SLACK_WEBHOOK_URL:
        print("[INFO] SLACK_WEBHOOK_URL not set; skipping Slack notification.")
        return False
    try:
        status_code, _ = _curl_post_json(SLACK_WEBHOOK_URL, {"text": text}, timeout=10)
        return 200 <= status_code < 300
    except Exception as exc:
        print(f"[WARN] Slack webhook post failed: {exc}")
        return False


def _send_slack_reply(text: str, channel_id: str = "", bot_token: str = "") -> bool:
    token = (bot_token or SLACK_BOT_TOKEN).strip().strip("[]\"'")
    channel = (channel_id or SLACK_CHANNEL_ID).strip().strip("[]\"'")

    if token and channel:
        try:
            _, raw = _curl_post_json(
                "https://slack.com/api/chat.postMessage",
                {"channel": channel, "text": text},
                headers={"Authorization": f"Bearer {token}"},
                timeout=10,
            )
            data = json.loads(raw)
            if data.get("ok"):
                return True
            print(f"[WARN] Slack chat.postMessage error: {data}")
        except Exception as exc:
            print(f"[WARN] Slack chat.postMessage failed: {exc}")

    return _post_slack(text)


def _detect_mime_type(image_path: Path) -> str:
    suffix = image_path.suffix.lower()
    if suffix == ".png":
        return "image/png"
    if suffix in {".jpg", ".jpeg"}:
        return "image/jpeg"
    if suffix == ".webp":
        return "image/webp"
    return "image/jpeg"


def _parse_money(value: Any, default: float = 0.0) -> float:
    if value is None:
        return default
    cleaned = str(value).replace("$", "").replace(",", "").strip()
    if not cleaned:
        return default
    return float(cleaned)


def _pdf_escape(text: str) -> str:
    ascii_only = text.encode("latin-1", errors="replace").decode("latin-1")
    return ascii_only.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


def _generate_invoice_pdf(
    pdf_path: Path,
    invoice_id: str,
    order_id: str,
    customer_name: str,
    calc: dict[str, Any],
    approval_mode: str,
    status: str,
    notes: str,
) -> str:
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import letter
    from reportlab.pdfgen import canvas

    pdf_path.parent.mkdir(parents=True, exist_ok=True)
    issued_date = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    clean_notes = (notes or "Clean POD match - zero discrepancies").replace("\u2014", "-").replace("\u2013", "-")

    c = canvas.Canvas(str(pdf_path), pagesize=letter)
    width, height = letter

    ivory = colors.Color(0.968, 0.961, 0.941)
    charcoal = colors.Color(0.122, 0.141, 0.157)
    slate = colors.Color(0.35, 0.40, 0.43)
    muted = colors.Color(0.45, 0.48, 0.50)

    c.setFillColor(ivory)
    c.rect(0, 0, width, height, stroke=0, fill=1)

    c.setFillColor(charcoal)
    c.rect(0, height - 92, width, 92, stroke=0, fill=1)

    c.setFillColor(colors.white)
    c.setFont("Helvetica-Bold", 18)
    c.drawString(42, height - 42, "COMMERCIAL INVOICE")
    c.setFont("Helvetica", 10)
    c.drawString(42, height - 64, "HOUSE OF MATRIARCHS  |  FREIGHT & POD RECONCILIATION")

    c.setFillColor(charcoal)
    c.setFont("Helvetica-Bold", 10)
    c.drawString(42, height - 120, f"Invoice ID: {invoice_id}")
    c.drawString(240, height - 120, f"Order ID: {order_id}")
    c.drawRightString(width - 42, height - 120, f"Date: {issued_date}")

    c.setFont("Helvetica", 10)
    c.drawString(42, height - 138, f"Bill To: {customer_name or 'Valued Client'}")
    c.setFillColor(slate)
    c.drawRightString(width - 42, height - 138, f"Status: {status} ({approval_mode})")

    c.setFillColor(charcoal)
    c.rect(42, height - 176, width - 84, 22, stroke=0, fill=1)
    c.setFillColor(colors.white)
    c.setFont("Helvetica-Bold", 9.5)
    c.drawString(50, height - 168, "PARTICULARS")
    c.drawString(305, height - 168, "DETAILS")
    c.drawRightString(width - 50, height - 168, "AMOUNT")

    rows = [
        (
            "Base Linehaul & Ordered Pallets",
            f"{calc['ordered_pallets']} pallets ordered",
            f"${calc['gross_amount']:,.2f}",
        ),
        (
            "Detention Charge",
            f"{calc['billable_detention_hrs']:.2f} billable hrs",
            f"${calc['detention_charge']:,.2f}",
        ),
        (
            "Pallet Shortage / Damage Deduction",
            f"{calc['shortage_pallets']} pallet(s) short",
            f"-${calc['damage_deduction']:,.2f}",
        ),
    ]

    y = height - 202
    c.setFont("Helvetica", 10)
    for label, detail, amount in rows:
        c.setFillColor(charcoal)
        c.drawString(50, y, label)
        c.setFillColor(muted)
        c.drawString(305, y, detail)
        c.setFillColor(charcoal)
        c.drawRightString(width - 50, y, amount)
        c.setStrokeColor(colors.Color(0.82, 0.80, 0.76))
        c.line(42, y - 10, width - 42, y - 10)
        y -= 30

    y -= 6
    c.setFillColor(charcoal)
    c.rect(width - 260, y - 8, 218, 28, stroke=0, fill=1)
    c.setFont("Helvetica-Bold", 11)
    c.drawString(42, y + 2, "FINAL INVOICE TOTAL")
    c.setFillColor(colors.white)
    c.drawRightString(width - 50, y + 2, f"${calc['final_invoice_amount']:,.2f}")

    y -= 48
    c.setFillColor(charcoal)
    c.setFont("Helvetica-Bold", 10)
    c.drawString(42, y, "AUDIT & RECONCILIATION REMARKS")

    y -= 18
    c.setFont("Helvetica", 9.5)
    c.setFillColor(slate)
    remaining = clean_notes
    while remaining and y > 90:
        c.drawString(42, y, remaining[:92])
        remaining = remaining[92:]
        y -= 14

    c.setFillColor(muted)
    c.setFont("Helvetica", 9.5)
    c.drawString(42, 54, "Thank you for partnering with House of Matriarchs.")
    c.save()
    return str(pdf_path)

def _post_slack(text: str) -> bool:
    if not SLACK_WEBHOOK_URL:
        print("[INFO] SLACK_WEBHOOK_URL not set; skipping Slack notification.")
        return False
    try:
        status_code, _ = _curl_post_json(SLACK_WEBHOOK_URL, {"text": text}, timeout=10)
        return 200 <= status_code < 300
    except Exception as exc:
        print(f"[WARN] Slack webhook post failed: {exc}")
        return False


def _send_slack_reply(text: str, channel_id: str = "", bot_token: str = "") -> bool:
    token = (bot_token or SLACK_BOT_TOKEN).strip().strip("[]\"'")
    channel = (channel_id or SLACK_CHANNEL_ID).strip().strip("[]\"'")

    if token and channel:
        try:
            _, raw = _curl_post_json(
                "https://slack.com/api/chat.postMessage",
                {"channel": channel, "text": text},
                headers={"Authorization": f"Bearer {token}"},
                timeout=10,
            )
            data = json.loads(raw)
            if data.get("ok"):
                return True
            print(f"[WARN] Slack chat.postMessage error: {data}")
        except Exception as exc:
            print(f"[WARN] Slack chat.postMessage failed: {exc}")

    return _post_slack(text)


def _detect_mime_type(image_path: Path) -> str:
    suffix = image_path.suffix.lower()
    if suffix == ".png":
        return "image/png"
    if suffix in {".jpg", ".jpeg"}:
        return "image/jpeg"
    if suffix == ".webp":
        return "image/webp"
    return "image/jpeg"


def _parse_money(value: Any, default: float = 0.0) -> float:
    if value is None:
        return default
    cleaned = str(value).replace("$", "").replace(",", "").strip()
    if not cleaned:
        return default
    return float(cleaned)


def _pdf_escape(text: str) -> str:
    ascii_only = text.encode("latin-1", errors="replace").decode("latin-1")
    return ascii_only.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


def _generate_invoice_pdf(
    pdf_path: Path,
    invoice_id: str,
    order_id: str,
    customer_name: str,
    calc: dict[str, Any],
    approval_mode: str,
    status: str,
    notes: str,
) -> str:
    pdf_path.parent.mkdir(parents=True, exist_ok=True)
    issued_date = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    lines = [
        ("HOUSE OF MATRIARCHS  |  FREIGHT & POD COMMERCIAL INVOICE", 14, 740),
        (f"Invoice ID: {invoice_id}    |    Order ID: {order_id}    |    Date: {issued_date}", 10, 718),
        (f"Bill To: {customer_name or 'Valued Client'}    |    Status: {status} ({approval_mode})", 10, 700),
        ("--------------------------------------------------------------------------------", 10, 682),
        ("PARTICULARS                                      DETAILS                 AMOUNT", 10, 664),
        ("--------------------------------------------------------------------------------", 10, 648),
        (
            f"Base Linehaul & Ordered Pallets                  {calc['ordered_pallets']} pallets ordered",
            10,
            626,
        ),
        (
            f"                                                 Amount:              ${calc['gross_amount']:10.2f}",
            10,
            610,
        ),
        (
            f"Detention Charge                                 {calc['billable_detention_hrs']:.2f} billable hrs",
            10,
            586,
        ),
        (
            f"                                                 Amount:              ${calc['detention_charge']:10.2f}",
            10,
            570,
        ),
        (
            f"Pallet Shortage / Damage Deduction               {calc['shortage_pallets']} pallet(s) short",
            10,
            546,
        ),
        (
            f"                                                 Deduction:          -${calc['damage_deduction']:10.2f}",
            10,
            530,
        ),
        ("--------------------------------------------------------------------------------", 10, 508),
        (
            f"FINAL INVOICE TOTAL                                                  ${calc['final_invoice_amount']:10.2f}",
            12,
            486,
        ),
        ("--------------------------------------------------------------------------------", 10, 466),
        ("AUDIT & RECONCILIATION REMARKS:", 10, 444),
    ]

    wrapped_notes: list[str] = []
    remaining = notes or "Clean POD match — zero discrepancies"
    while remaining:
        wrapped_notes.append(remaining[:78])
        remaining = remaining[78:]

    y = 426
    for chunk in wrapped_notes[:6]:
        lines.append((chunk, 9, y))
        y -= 15

    lines.append(("Thank you for partnering with House of Matriarchs.", 10, 310))

    stream_parts = ["BT", "/F1 10 Tf"]
    current_size = 10
    for text, size, y_pos in lines:
        if size != current_size:
            stream_parts.append(f"/F1 {size} Tf")
            current_size = size
        stream_parts.append(f"1 0 0 1 48 {y_pos} Tm ({_pdf_escape(text)}) Tj")
    stream_parts.append("ET")
    stream_bytes = ("\n".join(stream_parts) + "\n").encode("latin-1", errors="replace")

    bg_stream = (
        "q\n"
        "0.968 0.961 0.941 rg\n"
        "0 0 612 792 re f\n"
        "0.122 0.141 0.157 rg\n"
        "0 756 612 36 re f\n"
        "Q\n"
    ).encode("latin-1")
    full_stream = bg_stream + stream_bytes

    objects: list[bytes] = [
        b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n",
        b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n",
        (
            b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
            b"/Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>\nendobj\n"
        ),
        b"4 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>\nendobj\n",
        (
            f"5 0 obj\n<< /Length {len(full_stream)} >>\nstream\n".encode("latin-1")
            + full_stream
            + b"endstream\nendobj\n"
        ),
    ]

    pdf_out = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for obj in objects:
        offsets.append(len(pdf_out))
        pdf_out.extend(obj)

    xref_pos = len(pdf_out)
    pdf_out.extend(f"xref\n0 {len(objects) + 1}\n".encode("latin-1"))
    pdf_out.extend(b"0000000000 65535 f \n")
    for off in offsets[1:]:
        pdf_out.extend(f"{off:010d} 00000 n \n".encode("latin-1"))

    pdf_out.extend(
        (
            f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\n"
            f"startxref\n{xref_pos}\n%%EOF\n"
        ).encode("latin-1")
    )

    pdf_path.write_bytes(bytes(pdf_out))
    return str(pdf_path)


def _append_csv_row(csv_path: Path, fieldnames: list[str], row: dict[str, Any]) -> None:
    file_exists = csv_path.exists() and csv_path.stat().st_size > 0
    with csv_path.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow({k: row.get(k, "") for k in fieldnames})


def _log_eval_to_csv(pod_path: Path, run_id: str, executed_at: str, result: dict[str, Any]) -> None:
    ext = result["extracted"]
    calc = result["calculations"]
    fieldnames = [
        "run_id",
        "executed_at",
        "pod_file",
        "extracted_order_id",
        "customer_name",
        "source_system",
        "extracted_delivered_pallets",
        "expected_delivered_pallets",
        "extracted_detention_hours",
        "expected_detention_hours",
        "signature_present",
        "shortage_pallets",
        "billable_detention_hrs",
        "route",
        "accuracy_status",
        "reasons",
        "notes",
    ]
    row = {
        "run_id": run_id,
        "executed_at": executed_at,
        "pod_file": str(pod_path),
        "extracted_order_id": ext["order_id"],
        "customer_name": result["customer_name"],
        "source_system": result["source_system"],
        "extracted_delivered_pallets": ext["delivered_pallets"],
        "expected_delivered_pallets": calc["ordered_pallets"],
        "extracted_detention_hours": ext["detention_hours"],
        "expected_detention_hours": "",
        "signature_present": ext["signature_present"],
        "shortage_pallets": calc["shortage_pallets"],
        "billable_detention_hrs": calc["billable_detention_hrs"],
        "route": result["route"],
        "accuracy_status": "UNVERIFIED",
        "reasons": "; ".join(result["reasons"]) if result["reasons"] else "Clean POD match",
        "notes": ext.get("notes", ""),
    }
    _append_csv_row(EVALS_CSV_PATH, fieldnames, row)


def _log_invoice_to_csv(
    invoice_id: str,
    result: dict[str, Any],
    approval_mode: str,
    status: str,
    pdf_file: str = "",
    custom_notes: str = "",
) -> None:
    calc = result["calculations"]
    notes = custom_notes or (
        "; ".join(result["reasons"]) if result["reasons"] else "Clean POD match — zero discrepancies"
    )
    resolved_pdf = pdf_file or (str(INVOICES_DIR / f"{invoice_id}.pdf") if status == "ISSUED" else "")
    fieldnames = [
        "recorded_at",
        "invoice_id",
        "order_id",
        "customer_name",
        "gross_amount",
        "detention_charge",
        "damage_deduction",
        "final_invoice_amount",
        "approval_mode",
        "status",
        "pdf_file",
        "notes",
    ]
    row = {
        "recorded_at": datetime.now(timezone.utc).isoformat(),
        "invoice_id": invoice_id,
        "order_id": result["order_id"],
        "customer_name": result["customer_name"],
        "gross_amount": calc["gross_amount"],
        "detention_charge": calc["detention_charge"],
        "damage_deduction": calc["damage_deduction"],
        "final_invoice_amount": calc["final_invoice_amount"],
        "approval_mode": approval_mode,
        "status": status,
        "pdf_file": resolved_pdf,
        "notes": notes,
    }
    _append_csv_row(INVOICES_CSV_PATH, fieldnames, row)


def _init_duckdb() -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(str(DUCKDB_PATH))
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS reconciliation_runs (
            run_id VARCHAR PRIMARY KEY,
            executed_at VARCHAR,
            order_id VARCHAR,
            customer_name VARCHAR,
            pod_path VARCHAR,
            source_system VARCHAR,
            route VARCHAR,
            ordered_pallets INTEGER,
            delivered_pallets INTEGER,
            shortage_pallets INTEGER,
            billable_detention_hrs DOUBLE,
            gross_amount DOUBLE,
            detention_charge DOUBLE,
            damage_deduction DOUBLE,
            final_invoice_amount DOUBLE,
            reasons VARCHAR
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS ledger_invoices (
            event_id VARCHAR PRIMARY KEY,
            recorded_at VARCHAR,
            invoice_id VARCHAR,
            order_id VARCHAR,
            gross_amount DOUBLE,
            detention_charge DOUBLE,
            damage_deduction DOUBLE,
            final_invoice_amount DOUBLE,
            approval_mode VARCHAR,
            status VARCHAR,
            notes VARCHAR
        )
        """
    )
    return conn


def _fetch_all_sheet_orders() -> list[dict[str, Any]]:
    if not ORDERS_SHEET_CSV_URL:
        return []
    try:
        raw_csv = _curl_get_text(
            ORDERS_SHEET_CSV_URL,
            headers={"User-Agent": "POD-Reconciler/1.0"},
            timeout=10,
        ).lstrip("\ufeff")
        reader = csv.DictReader(io.StringIO(raw_csv))
        orders: list[dict[str, Any]] = []
        for row in reader:
            row_order_id = str(row.get("order_id") or "").strip().upper()
            if not row_order_id:
                continue
            orders.append(
                {
                    "order_id": row_order_id,
                    "customer_name": str(row.get("customer_name") or "").strip(),
                    "ordered_pallets": int(_parse_money(row.get("ordered_pallets"), 0)),
                    "pallet_rate": _parse_money(row.get("pallet_rate"), 0.0),
                    "linehaul_rate": _parse_money(row.get("linehaul_rate"), 0.0),
                    "free_waiting_hours": _parse_money(row.get("free_waiting_hours"), 2.0),
                    "detention_rate_per_hr": _parse_money(row.get("detention_rate_per_hr"), 0.0),
                    "damage_deduction_per_pallet": _parse_money(
                        row.get("damage_deduction_per_pallet"), 0.0
                    ),
                }
            )
        return orders
    except Exception as exc:
        print(f"[WARN] Could not load live Google Sheet ({exc}); falling back to SQLite.")
        return []


def _fetch_order_from_sheet(order_id: str) -> dict[str, Any] | None:
    target = order_id.strip().upper()
    for row in _fetch_all_sheet_orders():
        if row["order_id"] == target:
            return row
    return None


def _fetch_order_from_sqlite(order_id: str) -> dict[str, Any] | None:
    if not DB_PATH.exists():
        return None
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    row = cur.execute(
        "SELECT * FROM booked_orders WHERE order_id = ?",
        (order_id.strip().upper(),),
    ).fetchone()
    conn.close()
    return dict(row) if row else None


def _get_order(order_id: str) -> tuple[dict[str, Any], str]:
    normalized = order_id.strip().upper()
    order = _fetch_order_from_sheet(normalized)
    if order is not None:
        return order, "google_sheets_csv"
    order = _fetch_order_from_sqlite(normalized)
    if order is not None:
        return order, "sqlite_fallback"
    raise ValueError(f"Order {normalized} not found in Google Sheet or booked_orders")


def _compute_financials(
    order: dict[str, Any],
    delivered_pallets: int,
    detention_hrs: float,
    waive_detention: bool = False,
) -> dict[str, Any]:
    ordered_pallets = int(order["ordered_pallets"])
    shortage_pallets = max(0, ordered_pallets - delivered_pallets)

    free_hours = float(order["free_waiting_hours"])
    billable_detention_hrs = (
        0.0 if waive_detention else max(0.0, round(detention_hrs - free_hours, 2))
    )

    gross_amount = round(
        float(order["linehaul_rate"]) + (ordered_pallets * float(order["pallet_rate"])),
        2,
    )
    detention_charge = round(billable_detention_hrs * float(order["detention_rate_per_hr"]), 2)
    damage_deduction = round(shortage_pallets * float(order["damage_deduction_per_pallet"]), 2)
    final_invoice_amount = round(gross_amount + detention_charge - damage_deduction, 2)

    return {
        "ordered_pallets": ordered_pallets,
        "delivered_pallets": delivered_pallets,
        "shortage_pallets": shortage_pallets,
        "free_waiting_hours": free_hours,
        "billable_detention_hrs": billable_detention_hrs,
        "gross_amount": gross_amount,
        "detention_charge": detention_charge,
        "damage_deduction": damage_deduction,
        "final_invoice_amount": final_invoice_amount,
    }


def _log_run_to_duckdb(
    pod_path: Path,
    source_system: str,
    result: dict[str, Any],
) -> tuple[str, str]:
    run_id = str(uuid.uuid4())
    executed_at = datetime.now(timezone.utc).isoformat()
    calc = result["calculations"]
    reasons_str = "; ".join(result["reasons"]) if result["reasons"] else "Clean POD match"

    conn = _init_duckdb()
    conn.execute("DELETE FROM reconciliation_runs WHERE pod_path = ?", (str(pod_path),))
    conn.execute(
        """
        INSERT INTO reconciliation_runs VALUES (
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
        )
        """,
        (
            run_id,
            executed_at,
            result["order_id"],
            result["customer_name"],
            str(pod_path),
            source_system,
            result["route"],
            calc["ordered_pallets"],
            calc["delivered_pallets"],
            calc["shortage_pallets"],
            calc["billable_detention_hrs"],
            calc["gross_amount"],
            calc["detention_charge"],
            calc["damage_deduction"],
            calc["final_invoice_amount"],
            reasons_str,
        ),
    )
    conn.close()
    return run_id, executed_at


def extract_pod_data(image_path: Path) -> PodExtraction:
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    model = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite").strip()

    if not api_key or api_key == "your_gemini_key_here":
        stem = image_path.stem
        if "ORD-1001" in stem or "ORD-2001" in stem:
            return PodExtraction(
                order_id="ORD-2001" if "ORD-2001" in stem else "ORD-1001",
                delivered_pallets=20 if "ORD-2001" in stem else 10,
                detention_hours=0.0 if "ORD-2001" in stem else 1.0,
                signature_present=True,
                notes="All pallets received in good condition.",
            )
        return PodExtraction(
            order_id="ORD-2002" if "ORD-2002" in stem else "ORD-1002",
            delivered_pallets=8,
            detention_hours=4.5,
            signature_present=True,
            notes="2 pallets refused/damaged at dock; 4.5 hrs waiting at gate.",
        )

    client = genai.Client(api_key=api_key)
    image_bytes = image_path.read_bytes()
    mime_type = _detect_mime_type(image_path)

    prompt = (
        "Extract POD fields accurately from this freight delivery image. "
        "Return ONLY valid JSON matching these keys: "
        "order_id (string), delivered_pallets (int), detention_hours (float), "
        "signature_present (bool), notes (string)."
    )

    response = client.models.generate_content(
        model=model,
        contents=[
            types.Part.from_bytes(data=image_bytes, mime_type=mime_type),
            prompt,
        ],
    )

    raw_text = (response.text or "").strip()
    cleaned = raw_text.removeprefix("```json").removeprefix("```").removesuffix("```").strip()
    data = json.loads(cleaned)
    return PodExtraction(**data)


def parse_clerk_reply(reply_text: str) -> ClerkAmendment:
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    model = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite").strip()

    client = genai.Client(api_key=api_key)
    prompt = (
        "You are a freight billing parser. Extract the clerk's instruction into structured JSON.\n"
        f"Clerk reply: {reply_text!r}\n\n"
        "Rules:\n"
        "- order_id: uppercase order ID like ORD-2002.\n"
        "- action: 'APPROVE' if the clerk approves/releases the invoice (even with waivers/adjustments), "
        "or 'REJECT' if they reject/cancel/hold it.\n"
        "- waive_detention: true if the clerk says to waive, remove, or drop detention charges.\n"
        "- override_detention_hours: float if they specify exact hours (e.g. 'set detention to 2 hours'), else null.\n"
        "- override_delivered_pallets: int if they specify an updated delivered pallet count (e.g. 'all 20 pallets delivered'), else null.\n"
        "- reason_note: concise summary of the clerk's explanation."
    )

    response = client.models.generate_content(
        model=model,
        contents=prompt,
        config=types.GenerateContentConfig(
            response_mime_type="application/json",
            response_schema=ClerkAmendment,
        ),
    )

    data = json.loads((response.text or "").strip())
    data["order_id"] = data["order_id"].strip().upper()
    return ClerkAmendment(**data)


def reconcile_pod(image_path: Path) -> dict[str, Any]:
    extracted = extract_pod_data(image_path)
    order, source_system = _get_order(extracted.order_id)

    calc = _compute_financials(
        order=order,
        delivered_pallets=int(extracted.delivered_pallets),
        detention_hrs=float(extracted.detention_hours),
        waive_detention=False,
    )

    reasons: list[str] = []
    if calc["shortage_pallets"] > 0:
        reasons.append(
            f"Pallet shortage: {calc['shortage_pallets']} missing/refused (-${calc['damage_deduction']:.2f})"
        )
    if calc["billable_detention_hrs"] > 0:
        reasons.append(
            f"Detention over {calc['free_waiting_hours']:.1f}h free limit: "
            f"{calc['billable_detention_hrs']:.2f}h billable (+${calc['detention_charge']:.2f})"
        )
    if not extracted.signature_present:
        reasons.append("Missing receiver signature")

    route = "AUTO_INVOICE" if not reasons else "NEEDS_APPROVAL"

    result: dict[str, Any] = {
        "order_id": extracted.order_id.strip().upper(),
        "customer_name": order["customer_name"],
        "source_system": source_system,
        "pod_file": str(image_path),
        "route": route,
        "reasons": reasons,
        "extracted": extracted.model_dump(),
        "calculations": calc,
    }

    run_id, executed_at = _log_run_to_duckdb(image_path, source_system, result)
    _log_eval_to_csv(image_path, run_id, executed_at, result)
    result["duckdb_run_id"] = run_id

    if route == "NEEDS_APPROVAL":
        draft_invoice_id = f"INV-{result['order_id']}"
        draft_pdf_path = INVOICES_DIR / f"{draft_invoice_id}.pdf"
        _generate_invoice_pdf(
            pdf_path=draft_pdf_path,
            invoice_id=draft_invoice_id,
            order_id=result["order_id"],
            customer_name=result["customer_name"],
            calc=calc,
            approval_mode="PENDING_HITL",
            status="DRAFT_EXCEPTION",
            notes="; ".join(reasons) if reasons else "Exception pending clerk review",
        )
        base_url = (INVOICE_BASE_URL or "http://localhost:8000").rstrip("/")
        view_url = f"{base_url}/invoices/{draft_invoice_id}.pdf"
        reasons_bullets = "\n".join(f"• {r}" for r in reasons)
        _post_slack(
            f":warning: *POD Exception — Clerk Approval Needed ({result['order_id']})*\n"
            f"*Customer:* {result['customer_name']}\n"
            f"*Proposed Total:* ${calc['final_invoice_amount']:,.2f} "
            f"(Gross ${calc['gross_amount']:,.2f} + Detention ${calc['detention_charge']:,.2f} - Damage${calc['damage_deduction']:,.2f})\n"
            f"*Flags:*\n{reasons_bullets}\n"
            f"*Invoice Preview (Browser):* <{view_url}|Open {draft_invoice_id} in Browser>\n"
            f"_Reply with an instruction, e.g._ `{result['order_id']} waive detention because gate was closed, approve`"
        )

    return result


def save_invoice(
    invoice_id: str,
    result: dict[str, Any],
    approval_mode: str,
    status: str,
    pdf_file: str = "",
    custom_notes: str = "",
) -> None:
    calc = result["calculations"]
    notes = custom_notes or (
        "; ".join(result["reasons"]) if result["reasons"] else "Clean POD match — zero discrepancies"
    )

    generated_pdf_path = ""
    if status in {"ISSUED", "INVOICED", "INVOICED_ADJUSTED"}:
        target_pdf = Path(pdf_file) if pdf_file else (INVOICES_DIR / f"{invoice_id}.pdf")
        generated_pdf_path = _generate_invoice_pdf(
            pdf_path=target_pdf,
            invoice_id=invoice_id,
            order_id=result["order_id"],
            customer_name=result["customer_name"],
            calc=calc,
            approval_mode=approval_mode,
            status=status,
            notes=notes,
        )

    if DB_PATH.exists():
        conn = sqlite3.connect(DB_PATH)
        cur = conn.cursor()
        cur.execute(
            """
            INSERT OR REPLACE INTO generated_invoices (
                invoice_id, order_id, gross_amount, detention_charge, damage_deduction,
                final_invoice_amount, approval_mode, status, notes
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                invoice_id,
                result["order_id"],
                calc["gross_amount"],
                calc["detention_charge"],
                calc["damage_deduction"],
                calc["final_invoice_amount"],
                approval_mode,
                status,
                notes,
            ),
        )
        cur.execute(
            "UPDATE booked_orders SET status = ? WHERE order_id = ?",
            (status, result["order_id"]),
        )
        conn.commit()
        conn.close()

    duck_conn = _init_duckdb()
    duck_conn.execute(
        """
        INSERT INTO ledger_invoices VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            str(uuid.uuid4()),
            datetime.now(timezone.utc).isoformat(),
            invoice_id,
            result["order_id"],
            calc["gross_amount"],
            calc["detention_charge"],
            calc["damage_deduction"],
            calc["final_invoice_amount"],
            approval_mode,
            status,
            notes,
        ),
    )
    duck_conn.close()
    _log_invoice_to_csv(
        invoice_id,
        result,
        approval_mode,
        status,
        pdf_file=generated_pdf_path,
        custom_notes=notes,
    )
    post_to_sheets(
        event_type="invoice_saved",
        order_id=result.get("order_id", ""),
        customer_name=result.get("customer_name", ""),
        pod_file=str(result.get("image_path") or result.get("pod_file") or ""),
        status=status,
        invoice_id=invoice_id,
        final_amount=calc.get("final_invoice_amount", ""),
        invoice_url_or_path=generated_pdf_path or pdf_file,
        notes=f"{approval_mode}: {notes}".strip(": "),
    )


def process_clerk_reply(reply_text: str) -> dict[str, Any]:
    amendment = parse_clerk_reply(reply_text)
    order, source_system = _get_order(amendment.order_id)

    duck_conn = _init_duckdb()
    latest_run = duck_conn.execute(
        """
        SELECT run_id, delivered_pallets, billable_detention_hrs, reasons
        FROM reconciliation_runs
        WHERE order_id = ?
        ORDER BY executed_at DESC
        LIMIT 1
        """,
        (amendment.order_id,),
    ).fetchone()
    duck_conn.close()

    if latest_run is None:
        raise ValueError(
            f"No reconciliation run found in DuckDB for {amendment.order_id}. Run POD extraction first."
        )

    _, prior_delivered_pallets, prior_billable_detention, prior_reasons = latest_run

    resolved_pallets = (
        amendment.override_delivered_pallets
        if amendment.override_delivered_pallets is not None
        else int(prior_delivered_pallets)
    )

    if amendment.waive_detention:
        resolved_detention_hrs = 0.0
    elif amendment.override_detention_hours is not None:
        resolved_detention_hrs = float(amendment.override_detention_hours)
    else:
        resolved_detention_hrs = float(prior_billable_detention) + float(order["free_waiting_hours"])

    calc = _compute_financials(
        order=order,
        delivered_pallets=resolved_pallets,
        detention_hrs=resolved_detention_hrs,
        waive_detention=amendment.waive_detention,
    )

    status = "ISSUED" if amendment.action == "APPROVE" else "REJECTED"
    invoice_id = (
        f"INV-{amendment.order_id}-{uuid.uuid4().hex[:6].upper()}"
        if status == "ISSUED"
        else f"REJ-{amendment.order_id}-{uuid.uuid4().hex[:6].upper()}"
    )
    pdf_file = str(INVOICES_DIR / f"{invoice_id}.pdf") if status == "ISSUED" else ""
    audit_note = (
        f"Clerk Override ({amendment.action}): {amendment.reason_note or reply_text} "
        f"| Prior flags: {prior_reasons}"
    )

    result: dict[str, Any] = {
        "order_id": amendment.order_id,
        "customer_name": order["customer_name"],
        "source_system": source_system,
        "route": "HUMAN_OVERRIDE",
        "reasons": [audit_note],
        "amendment": amendment.model_dump(),
        "calculations": calc,
        "invoice_id": invoice_id,
        "pdf_file": pdf_file,
        "status": status,
    }

    save_invoice(
        invoice_id=invoice_id,
        result=result,
        approval_mode="HUMAN_OVERRIDE",
        status=status,
        pdf_file=pdf_file,
        custom_notes=audit_note,
    )

    if status == "ISSUED":
        invoice_link = _format_invoice_link(pdf_file, invoice_id)
        _send_slack_reply(
            f":white_check_mark: *Clerk Override Approved — Invoice Issued ({invoice_id})*\n"
            f"*Order:* {amendment.order_id} ({order['customer_name']})\n"
            f"*Recalculated Total:* ${calc['final_invoice_amount']:,.2f} "
            f"(Gross ${calc['gross_amount']:,.2f} + Detention ${calc['detention_charge']:,.2f} - Damage${calc['damage_deduction']:,.2f})\n"
            f"*PDF:* {invoice_link}\n"
            f"*Audit Note:* {amendment.reason_note or reply_text}"
        )
    else:
        _send_slack_reply(
            f":octagonal_sign: *Invoice Held / Rejected by Clerk ({amendment.order_id})*\n"
            f"*Customer:* {order['customer_name']}\n"
            f"*Audit Note:* {amendment.reason_note or reply_text}"
        )

    return result


def _collect_source_of_truth_snapshot() -> dict[str, Any]:
    orders = _fetch_all_sheet_orders()
    if not orders and DB_PATH.exists():
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        orders = [dict(r) for r in conn.execute("SELECT * FROM booked_orders").fetchall()]
        conn.close()

    duck_conn = _init_duckdb()
    runs = [
        dict(zip([c[0] for c in duck_conn.description], row))
        for row in duck_conn.execute(
            "SELECT * FROM reconciliation_runs ORDER BY executed_at DESC"
        ).fetchall()
    ]
    invoices = [
        dict(zip([c[0] for c in duck_conn.description], row))
        for row in duck_conn.execute(
            "SELECT * FROM ledger_invoices ORDER BY recorded_at DESC"
        ).fetchall()
    ]
    duck_conn.close()

    return {
        "orders": orders,
        "reconciliation_runs": runs,
        "invoices": invoices,
    }


def _init_slack_state_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS processed_slack_messages (
            ts TEXT PRIMARY KEY,
            processed_at TEXT NOT NULL
        )
        """
    )
    conn.commit()
    return conn


def _is_slack_message_processed(ts: str) -> bool:
    conn = _init_slack_state_db()
    row = conn.execute(
        "SELECT 1 FROM processed_slack_messages WHERE ts = ?",
        (ts,),
    ).fetchone()
    conn.close()
    return row is not None


def _mark_slack_message_processed(ts: str) -> None:
    conn = _init_slack_state_db()
    conn.execute(
        "INSERT OR IGNORE INTO processed_slack_messages (ts, processed_at) VALUES (?, ?)",
        (ts, datetime.now(timezone.utc).isoformat()),
    )
    conn.commit()
    conn.close()


def _looks_like_clerk_amendment(text: str) -> bool:
    lowered = text.strip().lower()
    if lowered.endswith("?"):
        return False
    has_order_ref = "ord-" in lowered or "order " in lowered
    action_words = (
        "approve",
        "reject",
        "hold",
        "cancel",
        "waive",
        "override",
        "amend",
        "update",
        "set detention",
        "set pallets",
        "reissue",
    )
    return has_order_ref and any(word in lowered for word in action_words)


def answer_clerk_question(question_text: str, post_to_slack: bool = True) -> str:
    snapshot = _collect_source_of_truth_snapshot()
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    model = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite").strip()

    if not api_key or api_key == "your_gemini_key_here":
        answer = (
            f"Source of Truth Snapshot — Orders: {len(snapshot['orders'])}, "
            f"Runs: {len(snapshot['reconciliation_runs'])}, Invoices: {len(snapshot['invoices'])}."
        )
    else:
        client = genai.Client(api_key=api_key)
        prompt = (
            "You are the billing and operations source-of-truth assistant for a freight POD reconciliation clerk.\n"
            "Answer ONLY using the Underlying Data JSON provided below (booked orders from the orders sheet/ERP, "
            "POD reconciliation runs from the DuckDB ledger, and generated invoices).\n"
            "If an order ID, customer, POD run, or invoice is not present in the data, say clearly that it was not found "
            "and do not guess or invent figures.\n\n"
            "Data & counting rules:\n"
            "- Booked orders (`orders`): represent all freight orders booked in the order sheet/ERP (for example, ORD-2001 through ORD-2006). "
            "An order can be booked without having a POD reconciled or an invoice issued yet.\n"
            "- PODs received / reconciled (`reconciliation_runs`): represent POD files processed through reconciliation. "
            "Count distinct `pod_path` values for unique POD files received, and distinct `order_id` values for unique orders reconciled. "
            "Never report raw run/row counts as unique PODs or unique orders without clearly labeling them as runs/rows, "
            "and explicitly note when a POD or order has multiple runs.\n"
            "- Unreconciled / pending orders: compare `orders` against `reconciliation_runs` and `invoices` to identify orders "
            "that are booked but have no POD run or no invoice yet.\n"
            "- Billing & exception details: answer questions about customer names, routes, ordered vs. delivered pallets, "
            "shortage pallets, free waiting hours, billable detention hours, gross amounts, detention charges, damage deductions, "
            "final invoice amounts, reasons/exceptions, and invoice statuses/approvals directly from the matching records.\n"
            "- When comparing or summarizing across records, show exact figures, order IDs, POD file paths, and invoice IDs.\n\n"
            "Formatting rules for Slack:\n"
            "- Use single asterisks (*bold*) for emphasis, NEVER double asterisks (**bold**).\n"
            "- Be clear, structured, and exact with currency amounts, pallet counts, detention hours, order IDs, invoice IDs, and statuses.\n"
            "- Include clickable invoice PDF links formatted as <URL|View INVOICE_ID PDF> if INVOICE_BASE_URL is known or mention the pdf_file.\n\n"
            f"Clerk Question: {question_text}\n\n"
            f"INVOICE_BASE_URL: {INVOICE_BASE_URL or 'not set'}\n"
            f"Underlying Data (JSON):\n{json.dumps(snapshot, indent=2)}"
        )
        response = client.models.generate_content(model=model, contents=prompt)
        answer = (response.text or "").strip().replace("**", "*")

    if post_to_slack:
        _send_slack_reply(f":mag: *Clerk Query:* {question_text}\n{answer}")
    return answer


def poll_slack_channel_once(seed_existing: bool = False) -> list[dict[str, Any]]:
    if not SLACK_BOT_TOKEN or not SLACK_CHANNEL_ID:
        raise RuntimeError(
            "Set SLACK_BOT_TOKEN and SLACK_CHANNEL_ID in .env to poll Slack messages directly."
        )

    url = (
        "[https://slack.com/api/conversations.history](https://slack.com/api/conversations.history)"
        f"?channel={urllib.parse.quote(SLACK_CHANNEL_ID)}&limit=15"
    )
    raw = _curl_get_text(
        url,
        headers={"Authorization": f"Bearer {SLACK_BOT_TOKEN}"},
        timeout=10,
    )
