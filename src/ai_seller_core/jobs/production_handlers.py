from __future__ import annotations

from ai_seller_core.dialog.scenario_runtime import ScenarioRuntime
from ai_seller_core.jobs.development_handlers import (
    ApiEventDecoder,
    IdentityMessageSanitizer,
)
from ai_seller_core.jobs.inbox_handler import build_inbound_event_handler
from ai_seller_core.jobs.worker import JobHandler


def build_production_handlers(
    *,
    worker_id: str,
    lease_seconds: int,
) -> dict[str, JobHandler]:
    return {
        "process_inbound_event": build_inbound_event_handler(
            worker_id=worker_id,
            decoder=ApiEventDecoder(),
            sanitizer=IdentityMessageSanitizer(),
            runtime_for_project=_scenario_runtime,
            lease_seconds=lease_seconds,
        )
    }


def _scenario_runtime(
    _project_id: str,
    _release_id: str,
    release_snapshot: dict[str, object],
) -> ScenarioRuntime:
    return ScenarioRuntime(release_snapshot)
