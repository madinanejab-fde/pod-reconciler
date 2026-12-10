import uuid
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel

from workflow_app import ExceptionApprovalDecision, build_workflow

app = FastAPI(title="Freight POD Reconciliation Agent API")
workflow = build_workflow()

# In-memory session store for pending HITL checkpoints during live demos
PENDING_SESSIONS: dict[str, dict[str, Any]] = {}


@app.get("/invoices/{filename}")
def get_invoice(filename: str):
    invoices_dir = Path("invoices").resolve()
    target = (invoices_dir / filename).resolve()
    if target.parent != invoices_dir or not target.exists():
        raise HTTPException(status_code=404, detail="Invoice not found")
    return FileResponse(path=target, media_type="application/pdf", headers={"Content-Disposition": f"inline; filename={target.name}"})


class ReconcileRequest(BaseModel):
    pod_path: str


class ApprovalRequest(BaseModel):
    session_id: str
    approved: bool
    reviewer_note: str = "Approved via Ops Console"


@app.post("/reconcile")
async def trigger_reconcile(payload: ReconcileRequest) -> dict[str, Any]:
    pod_file = Path(payload.pod_path)
    if not pod_file.exists():
        raise HTTPException(status_code=404, detail=f"POD file not found: {payload.pod_path}")

    outputs: list[Any] = []
    pending_request_id: str | None = None
    pending_data: Any = None

    async for ev in workflow.run(str(pod_file), stream=True):
        if ev.type == "output":
            outputs.append(ev.data)
        elif ev.type == "request_info":
            pending_request_id = ev.request_id
            pending_data = ev.data.model_dump() if hasattr(ev.data, "model_dump") else ev.data

    if pending_request_id is not None:
        session_id = str(uuid.uuid4())
        PENDING_SESSIONS[session_id] = {
            "request_id": pending_request_id,
            "pod_path": str(pod_file),
        }
        return {
            "status": "PAUSED_FOR_APPROVAL",
            "session_id": session_id,
            "request_id": pending_request_id,
            "approval_payload": pending_data,
        }

    return {
        "status": "COMPLETED",
        "outputs": outputs,
    }


@app.post("/approve")
async def approve_exception(payload: ApprovalRequest) -> dict[str, Any]:
    session = PENDING_SESSIONS.pop(payload.session_id, None)
    if session is None:
        raise HTTPException(status_code=404, detail="Unknown or already resolved session_id")

    responses = {
        session["request_id"]: ExceptionApprovalDecision(
            approved=payload.approved,
            reviewer_note=payload.reviewer_note,
        )
    }

    outputs: list[Any] = []
    async for ev in workflow.run(responses=responses, stream=True):
        if ev.type == "output":
            outputs.append(ev.data)

    return {
        "status": "RESUMED_AND_COMPLETED",
        "outputs": outputs,
    }

class AskRequest(BaseModel):
    question: str
    order_id: str | None = None


def _build_ask_context(question: str, order_id: str | None) -> dict[str, Any]:
    import re
    from reconciler import _get_order, _init_duckdb

    detected_order = order_id
    if not detected_order:
        match = re.search(r"\b(ORD-\d+)\b", question or "", re.IGNORECASE)
        if match:
            detected_order = match.group(1).upper()

    ctx: dict[str, Any] = {
        "order_id": detected_order,
        "order": None,
        "latest_run": None,
        "pending_session": None,
        "invoice_pdf_exists": False,
    }

    if detected_order:
        try:
            order_data, source_system = _get_order(detected_order)
            ctx["order"] = order_data
            ctx["order_source"] = source_system
        except Exception as exc:
            ctx["order_error"] = str(exc)

        try:
            conn = _init_duckdb()
            row = conn.execute(
                """
                SELECT run_id, delivered_pallets, billable_detention_hrs, reasons, executed_at
                FROM reconciliation_runs
                WHERE order_id = ?
                ORDER BY executed_at DESC
                LIMIT 1
                """,
                (detected_order,),
            ).fetchone()
            conn.close()
            if row:
                ctx["latest_run"] = {
                    "run_id": row[0],
                    "delivered_pallets": row[1],
                    "billable_detention_hrs": row[2],
                    "reasons": row[3],
                    "executed_at": str(row[4]),
                }
        except Exception as exc:
            ctx["duckdb_error"] = str(exc)

        for sid, sess in PENDING_SESSIONS.items():
            req = sess.get("request")
            req_order = getattr(req, "order_id", None) if req is not None else None
            if (req_order and req_order.upper() == detected_order) or sess.get("order_id") == detected_order:
                ctx["pending_session"] = {
                    "session_id": sid,
                    "order_id": req_order or sess.get("order_id"),
                    "reasons": getattr(req, "reasons", None),
                    "final_invoice_amount": getattr(req, "final_invoice_amount", None),
                    "calculations": getattr(req, "calculations", None),
                }
                break

        inv_path = Path("invoices") / f"INV-{detected_order}.pdf"
        ctx["invoice_pdf_exists"] = inv_path.exists()

    return ctx


@app.post("/ask")
def ask_agent(payload: AskRequest):
    import json
    import os
    from google import genai

    api_key = os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY")
    if not api_key:
        raise HTTPException(status_code=500, detail="GEMINI_API_KEY not configured")

    context = _build_ask_context(payload.question, payload.order_id)
    client = genai.Client(api_key=api_key)

    prompt = (
        "You are a concise plain-text assistant for freight POD reconciliation and invoicing.\n"
        "Answer ONLY using the provided context JSON. If a detail, live sheet row, or rate is not in context, "
        "say clearly what is missing rather than guessing. Do not use markdown tables or heavy formatting; "
        "write clear plain text.\n\n"
        f"Context:\n{json.dumps(context, default=str)}\n\n"
        f"Question: {payload.question}"
    )

    resp = client.models.generate_content(
        model="gemini-3.5-flash-lite",
        contents=prompt,
    )
    return {
        "order_id": context.get("order_id"),
        "answer": (resp.text or "").strip(),
    }
