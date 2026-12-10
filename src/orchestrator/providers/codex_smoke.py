"""Explicit, small subscription smoke experiment; never runs in CI or on startup."""

import argparse
import asyncio
import json
import subprocess
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from orchestrator.domain.runner import (
    ExecutionCheckpoint,
    ExecutionRequest,
    ExecutionResult,
    Outcome,
)
from orchestrator.providers.codex import CodexAdapter
from orchestrator.providers.codex_transport import ProviderError


async def experiment(
    model: str, reasoning: str, report_path: Path | None = None
) -> dict[str, object]:
    experiment_id = str(uuid4())
    observed_at = datetime.now(UTC).isoformat()
    if report_path is not None:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(
            json.dumps(
                {
                    "experiment_id": experiment_id,
                    "observed_at": observed_at,
                    "requested_model": model,
                    "requested_reasoning": reasoning,
                    "live_validation_complete": False,
                },
                indent=2,
            )
            + "\n"
        )
    adapter = CodexAdapter()
    capabilities = await adapter.capabilities()
    account = await adapter.account_status()
    before = await adapter.quota_snapshot()
    report: dict[str, object] = {
        "experiment_id": experiment_id,
        "observed_at": observed_at,
        "capabilities": capabilities.model_dump(mode="json"),
        "account": account.model_dump(mode="json"),
        "quota_before": before.model_dump(mode="json"),
        "requested_model": model,
        "requested_reasoning": reasoning,
    }

    def save(name: str, result: ExecutionResult) -> None:
        report[name] = result.model_dump(mode="json")
        print(name, result.outcome, f"{result.elapsed_seconds:.3f}s", result.error_code, flush=True)
        if report_path is not None:
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_text(json.dumps(report, indent=2) + "\n")

    with tempfile.TemporaryDirectory(prefix="orchestrator-llm10-smoke-") as temporary:
        root = Path(temporary).resolve()
        subprocess.run(["git", "init", "-q", str(root)], check=True)
        subprocess.run(
            [
                "git",
                "-C",
                str(root),
                "-c",
                "user.name=Georgi Slavchev",
                "-c",
                "user.email=141998846+slavch3g@users.noreply.github.com",
                "commit",
                "--allow-empty",
                "-qm",
                "LLM-10 disposable capability experiment",
            ],
            check=True,
        )
        sha = subprocess.check_output(
            ["git", "-C", str(root), "rev-parse", "HEAD"], text=True
        ).strip()

        def request(instructions: str, budget: float = 60) -> ExecutionRequest:
            return ExecutionRequest(
                attempt_id=uuid4(),
                role="DEV",
                issue_id="LLM-10",
                worktree=root,
                base_sha=sha,
                instructions=instructions,
                model=model,
                reasoning=reasoning,
                deadline=datetime.now(UTC) + timedelta(seconds=budget),
                time_budget_seconds=budget,
                sandbox="read-only",
            )

        marker = "ORCH_LLM10_7C2"
        first = await adapter.collect_result(
            await adapter.start(
                request(
                    f"Remember the synthetic marker {marker}. Use no tools. "
                    "Return status completed, "
                    f"summary exactly {marker}, evidence [], checkpoint null."
                )
            )
        )
        save("success", first)
        if first.outcome != Outcome.SUCCEEDED or first.checkpoint is None:
            report["live_validation_complete"] = False
            return report
        # A fresh adapter/server instance must recover the persisted session, not
        # merely reuse the in-memory conversation or copy the previous answer.
        recovery = CodexAdapter()
        resumed = await recovery.collect_result(
            await recovery.resume(
                first.checkpoint,
                request(
                    "Use no tools. Return status completed and summary exactly "
                    "the synthetic marker "
                    "I asked you to remember in the previous turn, evidence [], checkpoint null."
                ),
            )
        )
        save("resume", resumed)
        cancelled_handle = await adapter.start(
            request("Use no tools. Return a short synthetic completed result.")
        )
        async for event in adapter.stream_events(cancelled_handle):
            if event.kind == "turn_started":
                await adapter.interrupt(cancelled_handle)
                break
        cancelled = await adapter.collect_result(cancelled_handle)
        save("cancellation", cancelled)
        if not cancelled.process_stopped or (
            cancelled.checkpoint is not None and cancelled.checkpoint.requires_reconciliation
        ):
            report["live_validation_complete"] = False
            return report
        timed = await adapter.collect_result(
            await adapter.start(
                request(
                    "Run only the shell command /bin/sleep 20. Do not write files or use network. "
                    "After the command finishes, return a synthetic completed result.",
                    budget=12,
                )
            )
        )
        save("timeout", timed)
        recovered: ExecutionResult | None = None
        if (
            timed.outcome == Outcome.TIMED_OUT
            and timed.checkpoint is not None
            and timed.process_stopped
            and not timed.checkpoint.requires_reconciliation
        ):
            durable = ExecutionCheckpoint.model_validate_json(timed.checkpoint.model_dump_json())
            recovery_after_timeout = CodexAdapter()
            recovered = await recovery_after_timeout.collect_result(
                await recovery_after_timeout.resume(
                    durable,
                    request(
                        "Use no tools. The previous attempt timed out. Return status completed, "
                        "summary exactly ORCH_RECOVERED, evidence [], checkpoint null."
                    ),
                )
            )
            save("timeout_recovery", recovered)
        report["live_validation_complete"] = (
            first.outcome == Outcome.SUCCEEDED
            and resumed.outcome == Outcome.SUCCEEDED
            and resumed.payload is not None
            and resumed.payload.summary == marker
            and cancelled.outcome == Outcome.CANCELLED
            and timed.outcome == Outcome.TIMED_OUT
            and recovered is not None
            and recovered.outcome == Outcome.SUCCEEDED
            and recovered.payload is not None
            and recovered.payload.summary == "ORCH_RECOVERED"
            and all(
                result.process_stopped for result in (first, resumed, cancelled, timed, recovered)
            )
        )
        report["timeout_command_started"] = any(
            event.kind == "command_started" for event in timed.events
        )
        report["live_validation_complete"] = (
            report["live_validation_complete"] is True and report["timeout_command_started"] is True
        )
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", required=True)
    parser.add_argument("--reasoning", required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    try:
        report = asyncio.run(experiment(args.model, args.reasoning, args.report))
    except ProviderError as error:
        report = json.loads(args.report.read_text()) if args.report.exists() else {}
        report.update(live_validation_complete=False, smoke_error=error.code)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + "\n")
    print("live_validation_complete", report.get("live_validation_complete"))
    if report.get("live_validation_complete") is not True:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
