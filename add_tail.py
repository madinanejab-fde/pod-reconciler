from pathlib import Path

p = Path("reconciler.py")
src = p.read_text(encoding="utf-8")
marker = "\n\ndef reconcile_pod(image_path: Path):"
if marker in src:
    src = src.split(marker, 1)[0]

tail = """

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
        "route": route,
        "reasons": reasons,
        "extracted": extracted.model_dump(),
        "calculations": calc,
    }

    run_id, executed_at = _log_run_to_duckdb(image_path, source_system, result)
    _log_eval_to_csv(image_path, run_id, executed_at, result)
    result["duckdb_run_id"] = run_id

    if route == "NEEDS_APPROVAL":
        reasons_bullets = "\\n".join(f"• {r}" for r in reasons)
        _post_slack(
            f":warning: *POD Exception — Clerk Approval Needed ({result['order_id']})*\\n"
            f"*Customer:* {result['customer_name']}\\n"
            f"*Proposed Total:* ${calc['final_invoice_amount']:,.2f} "
            f"(Gross ${calc['gross_amount']:,.2f} + Detention ${calc['detention_charge']:,.2f} - Damage ${calc['damage_deduction']:,.2f})\\n"
            f"*Flags:*\\n{reasons_bullets}\\n"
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
    if status == "ISSUED":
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
            \"\"\"
            INSERT OR REPLACE INTO generated_invoices (
                invoice_id, order_id, gross_amount, detention_charge, damage_deduction,
                final_invoice_amount, approval_mode, status, notes
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            \"\"\",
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
        \"\"\"
        INSERT INTO ledger_invoices VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        \"\"\",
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


def process_clerk_reply(reply_text: str) -> dict[str, Any]:
    amendment = parse_clerk_reply(reply_text)
    order, source_system = _get_order(amendment.order_id)

    duck_conn = _init_duckdb()
    latest_run = duck_conn.execute(
        \"\"\"
        SELECT run_id, delivered_pallets, billable_detention_hrs, reasons
        FROM reconciliation_runs
        WHERE order_id = ?
        ORDER BY executed_at DESC
        LIMIT 1
        \"\"\",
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
            f":white_check_mark: *Clerk Override Approved — Invoice Issued ({invoice_id})*\\n"
            f"*Order:* {amendment.order_id} ({order['customer_name']})\\n"
            f"*Recalculated Total:* ${calc['final_invoice_amount']:,.2f} "
            f"(Gross ${calc['gross_amount']:,.2f} + Detention ${calc['detention_charge']:,.2f} - Damage ${calc['damage_deduction']:,.2f})\\n"
            f"*PDF:* {invoice_link}\\n"
            f"*Audit Note:* {amendment.reason_note or reply_text}"
        )
    else:
        _send_slack_reply(
            f":octagonal_sign: *Invoice Held / Rejected by Clerk ({amendment.order_id})*\\n"
            f"*Customer:* {order['customer_name']}\\n"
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
        \"\"\"
        CREATE TABLE IF NOT EXISTS processed_slack_messages (
            ts TEXT PRIMARY KEY,
            processed_at TEXT NOT NULL
        )
        \"\"\"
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
            "You are the billing source-of-truth assistant for a freight POD reconciliation clerk.\\n"
            "Answer ONLY using the Underlying Data JSON provided below (Orders sheet/ERP, POD reconciliation runs, and Invoices).\\n"
            "If an order ID, customer, POD run, or invoice is not present in the data, say clearly that it was not found.\\n"
            "Formatting rules for Slack:\\n"
            "- Use single asterisks (*bold*) for emphasis, NEVER double asterisks (**bold**).\\n"
            "- Be concise and exact with currency amounts, pallet counts, detention hours, order IDs, invoice IDs, and statuses.\\n"
            "- Include clickable invoice PDF links formatted as <URL|View INVOICE_ID PDF> if INVOICE_BASE_URL is known or mention the pdf_file.\\n\\n"
            f"Clerk Question: {question_text}\\n\\n"
            f"INVOICE_BASE_URL: {INVOICE_BASE_URL or 'not set'}\\n"
            f"Underlying Data (JSON):\\n{json.dumps(snapshot, indent=2)}"
        )
        response = client.models.generate_content(model=model, contents=prompt)
        answer = (response.text or "").strip().replace("**", "*")

    if post_to_slack:
        _send_slack_reply(f":mag: *Clerk Query:* {question_text}\\n{answer}")
    return answer


def poll_slack_channel_once(seed_existing: bool = False) -> list[dict[str, Any]]:
    if not SLACK_BOT_TOKEN or not SLACK_CHANNEL_ID:
        raise RuntimeError(
            "Set SLACK_BOT_TOKEN and SLACK_CHANNEL_ID in .env to poll Slack messages directly."
        )

    url = (
        "https://slack.com/api/conversations.history"
        f"?channel={urllib.parse.quote(SLACK_CHANNEL_ID)}&limit=15"
    )
    raw = _curl_get_text(
        url,
        headers={"Authorization": f"Bearer {SLACK_BOT_TOKEN}"},
        timeout=10,
    )
    payload = json.loads(raw)

    if not payload.get("ok"):
        raise RuntimeError(f"Slack conversations.history error: {payload}")

    messages = list(reversed(payload.get("messages", [])))

    if seed_existing:
        for msg in messages:
            ts = str(msg.get("ts") or "")
            if ts:
                _mark_slack_message_processed(ts)
        return []

    actions_taken: list[dict[str, Any]] = []
    for msg in messages:
        ts = str(msg.get("ts") or "")
        text = str(msg.get("text") or "").strip()
        if not ts or not text:
            continue
        if _is_slack_message_processed(ts):
            continue

        if msg.get("bot_id") or msg.get("subtype"):
            _mark_slack_message_processed(ts)
            continue

        _mark_slack_message_processed(ts)

        try:
            if _looks_like_clerk_amendment(text):
                res = process_clerk_reply(text)
                actions_taken.append({"ts": ts, "type": "AMENDMENT", "result": res})
            else:
                ans = answer_clerk_question(text, post_to_slack=True)
                actions_taken.append({"ts": ts, "type": "QUERY", "question": text, "answer": ans})
        except Exception as exc:
            err_msg = f":x: *Could not process clerk message:* `{text}`\\n*Reason:* {exc}"
            _send_slack_reply(err_msg)
            actions_taken.append({"ts": ts, "type": "ERROR", "text": text, "error": str(exc)})

    return actions_taken


def watch_slack_loop(poll_interval_seconds: int = 5) -> None:
    print(f"[INFO] Seeding existing Slack history for channel {SLACK_CHANNEL_ID}...")
    poll_slack_channel_once(seed_existing=True)
    print(
        f"[INFO] Watching Slack channel {SLACK_CHANNEL_ID} every {poll_interval_seconds}s. "
        "Type a question or invoice amendment in Slack (Ctrl+C to stop)..."
    )
    while True:
        try:
            actions = poll_slack_channel_once(seed_existing=False)
            if actions:
                print(json.dumps(actions, indent=2))
        except Exception as exc:
            print(f"[WARN] Slack poll cycle error: {exc}")
        time.sleep(poll_interval_seconds)


def _find_default_pod_image() -> Path:
    if INCOMING_PODS_DIR.exists():
        for ext in ("*.png", "*.jpg", "*.jpeg", "*.webp"):
            matches = sorted(INCOMING_PODS_DIR.glob(ext))
            if matches:
                return matches[0]
    raise FileNotFoundError("No POD image found in incoming_pods/.")


if __name__ == "__main__":
    args = sys.argv[1:]

    if "--watch-slack" in args:
        watch_slack_loop(poll_interval_seconds=5)
    elif "--poll-slack" in args:
        print(json.dumps(poll_slack_channel_once(seed_existing=False), indent=2))
    elif "--ask" in args:
        idx = args.index("--ask")
        question = " ".join(args[idx + 1 :]).strip()
        if not question:
            raise ValueError("Provide a question after --ask.")
        print(answer_clerk_question(question, post_to_slack=True))
    elif "--reply" in args:
        idx = args.index("--reply")
        reply = " ".join(args[idx + 1 :]).strip()
        if not reply:
            raise ValueError("Provide a clerk amendment instruction after --reply.")
        print(json.dumps(process_clerk_reply(reply), indent=2))
    else:
        pod_file = Path(args[0]) if args else _find_default_pod_image()
        out = reconcile_pod(pod_file)
        if out["route"] == "AUTO_INVOICE":
            inv_id = f"INV-{out['order_id']}-{uuid.uuid4().hex[:6].upper()}"
            pdf_path = str(INVOICES_DIR / f"{inv_id}.pdf")
            save_invoice(inv_id, out, approval_mode="AUTO", status="ISSUED", pdf_file=pdf_path)
            out["invoice_id"] = inv_id
            out["pdf_file"] = pdf_path
            invoice_link = _format_invoice_link(pdf_path, inv_id)
            _post_slack(
                f":rocket: *Auto-Invoice Issued ({inv_id})*\\n"
                f"*Order:* {out['order_id']} ({out['customer_name']})\\n"
                f"*Final Total:* ${out['calculations']['final_invoice_amount']:,.2f}\\n"
                f"*PDF:* {invoice_link}"
            )
        print(json.dumps(out, indent=2))
"""

p.write_text(src + tail, encoding="utf-8")
print("Wrote full tail successfully.")
