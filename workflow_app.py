import asyncio
import json
from pathlib import Path
from typing import Any, Never

from agent_framework import (
    Executor,
    WorkflowBuilder,
    WorkflowContext,
    handler,
    response_handler,
)
from pydantic import BaseModel

from reconciler import reconcile_pod, save_invoice


class ExceptionApprovalRequest(BaseModel):
    order_id: str
    customer_name: str
    reasons: list[str]
    final_invoice_amount: float
    calculations: dict[str, Any]


class ExceptionApprovalDecision(BaseModel):
    approved: bool
    reviewer_note: str = "Approved by Ops Manager"


def _apply_clerk_adjustments(calc: dict[str, Any], reviewer_note: str) -> dict[str, Any]:
    updated = dict(calc)
    note = (reviewer_note or "").lower()

    gross = float(updated.get("gross_amount", 0.0) or 0.0)
    detention = float(updated.get("detention_charge", 0.0) or 0.0)
    damage = float(updated.get("damage_deduction", 0.0) or 0.0)

    # Derive current shortage deduction if not explicitly stored as a separate key
    existing_shortage = float(updated.get("shortage_deduction", 0.0) or 0.0)
    if existing_shortage == 0.0:
        expected_final = gross + detention - damage
        current_final = float(updated.get("final_invoice_amount", expected_final) or expected_final)
        diff = round(expected_final - current_final, 2)
        if diff > 0:
            existing_shortage = diff

    if "waive detention" in note or "no detention" in note or "zero detention" in note:
        detention = 0.0
        updated["billable_detention_hrs"] = 0.0

    if "waive damage" in note or "no damage" in note or "zero damage" in note:
        damage = 0.0
        updated["damaged_pallets"] = 0

    if "waive shortage" in note or "no shortage" in note or "zero shortage" in note:
        existing_shortage = 0.0
        updated["shortage_pallets"] = 0

    updated["detention_charge"] = round(detention, 2)
    updated["damage_deduction"] = round(damage, 2)
    updated["shortage_deduction"] = round(existing_shortage, 2)
    updated["final_invoice_amount"] = round(gross + detention - damage - existing_shortage, 2)
    return updated


class PodReconciliationExecutor(Executor):
    def __init__(self, id: str = "pod_reconciler_exec") -> None:
        super().__init__(id=id)

    @handler
    async def handle_pod(self, pod_path_str: str, ctx: WorkflowContext[Never, str]) -> None:
        result = reconcile_pod(Path(pod_path_str))
        order_id = result["order_id"]

        if result["route"] == "AUTO_INVOICE":
            save_invoice(
                invoice_id=f"INV-{order_id}",
                result=result,
                approval_mode="AUTO_TOUCHLESS",
                status="INVOICED",
            )
            await ctx.yield_output(
                json.dumps(
                    {
                        "order_id": order_id,
                        "status": "AUTO_INVOICED",
                        "final_invoice_amount": result["calculations"]["final_invoice_amount"],
                    },
                    indent=2,
                )
            )
            return

        # Exception path -> store result on context state and pause at Human-in-the-Loop gate
        ctx.set_state(f"pending_result_{order_id}", result)
        await ctx.request_info(
            request_data=ExceptionApprovalRequest(
                order_id=order_id,
                customer_name=result["customer_name"],
                reasons=result["reasons"],
                final_invoice_amount=result["calculations"]["final_invoice_amount"],
                calculations=result["calculations"],
            ),
            response_type=ExceptionApprovalDecision,
        )

    @response_handler
    async def on_approval_decision(
        self,
        original_request: ExceptionApprovalRequest,
        decision: ExceptionApprovalDecision,
        ctx: WorkflowContext[Never, str],
    ) -> None:
        order_id = original_request.order_id
        result: dict[str, Any] | None = ctx.get_state(f"pending_result_{order_id}")

        if result is None:
            result = {
                "order_id": order_id,
                "reasons": original_request.reasons,
                "calculations": original_request.calculations,
            }

        if decision.approved:
            adjusted_calc = _apply_clerk_adjustments(
                result.get("calculations") or original_request.calculations or {},
                decision.reviewer_note,
            )
            result["calculations"] = adjusted_calc
            save_invoice(
                invoice_id=f"INV-{order_id}",
                result=result,
                approval_mode="HITL_APPROVED",
                status="INVOICED_ADJUSTED",
                custom_notes=decision.reviewer_note or "; ".join(result.get("reasons") or []),
            )
            final_status = "INVOICED_ADJUSTED"
            final_amount = adjusted_calc.get("final_invoice_amount", original_request.final_invoice_amount)
        else:
            save_invoice(
                invoice_id=f"INV-{order_id}",
                result=result,
                approval_mode="HITL_HELD",
                status="ON_HOLD",
                custom_notes=decision.reviewer_note or "; ".join(result.get("reasons") or []),
            )
            final_status = "ON_HOLD"
            final_amount = (result.get("calculations") or original_request.calculations or {}).get(
                "final_invoice_amount", original_request.final_invoice_amount
            )

        await ctx.yield_output(
            json.dumps(
                {
                    "order_id": order_id,
                    "status": final_status,
                    "reviewer_note": decision.reviewer_note,
                    "final_invoice_amount": final_amount,
                },
                indent=2,
            )
        )


def build_workflow():
    exec_node = PodReconciliationExecutor()
    return WorkflowBuilder(start_executor=exec_node).build()


async def run_demo() -> None:
    workflow = build_workflow()

    print("--- Running Scenario A: Clean POD (ORD-1001) ---")
    stream_a = workflow.run("sample_pods/pod_clean_ORD-1001.png", stream=True)
    async for ev in stream_a:
        if ev.type == "output":
            print(ev.data)

    print("\n--- Running Scenario B: Exception POD (ORD-1002) ---")
    pending_requests = []
    stream_b = workflow.run("sample_pods/pod_exception_ORD-1002.png", stream=True)
    async for ev in stream_b:
        if ev.type == "request_info":
            pending_requests.append(ev)
            print("PAUSED FOR OPS MANAGER APPROVAL:")
            req_data = ev.data
            if isinstance(req_data, BaseModel):
                print(req_data.model_dump_json(indent=2))
            else:
                print(json.dumps(req_data, indent=2, default=str))

    if pending_requests:
        req_ev = pending_requests[0]
        print("\nOps Manager approves adjusted deduction -> Resuming workflow...")
        responses = {
            req_ev.request_id: ExceptionApprovalDecision(
                approved=True,
                reviewer_note="Verified 2 pallets refused & 2.5h billable detention.",
            )
        }
        resume_stream = workflow.run(responses=responses, stream=True)
        async for ev in resume_stream:
            if ev.type == "output":
                print(ev.data)


if __name__ == "__main__":
    asyncio.run(run_demo())