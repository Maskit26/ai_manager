from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.dialog.settings import DialogSettingsV1
from ai_seller_core.persistence.access_policy import Principal, ProjectPermission
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.models import AuditLog, Project, ProjectDialogSettings


class DialogSettingsRevisionConflictError(Exception):
    def __init__(self, current_revision: int) -> None:
        super().__init__("Dialog settings revision is stale")
        self.current_revision = current_revision


class DialogSettingsPreconditionError(Exception):
    pass


def _require_transaction(session: AsyncSession) -> None:
    if not session.in_transaction():
        raise RuntimeError("Dialog settings operations require an active transaction")


async def get_active_dialog_settings(
    session: AsyncSession,
    *,
    project_id: str,
) -> ProjectDialogSettings:
    _require_transaction(session)
    record = await session.scalar(
        select(ProjectDialogSettings)
        .where(ProjectDialogSettings.project_id == project_id)
        .order_by(ProjectDialogSettings.revision.desc())
        .limit(1)
    )
    if record is None:
        raise LookupError("Dialog settings not found")
    return record


async def update_dialog_settings(
    session: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    expected_revision: int,
    settings: dict[str, object],
) -> ProjectDialogSettings:
    _require_transaction(session)
    project = await require_project_access(
        session,
        principal,
        project_id,
        permission=ProjectPermission.MANAGE,
    )
    await session.scalar(
        select(Project.id).where(Project.id == project.id).with_for_update()
    )

    current = await get_active_dialog_settings(session, project_id=project_id)
    if current.revision != expected_revision:
        raise DialogSettingsRevisionConflictError(current.revision)

    normalized = DialogSettingsV1.model_validate(settings).model_dump(mode="json")
    current_settings = DialogSettingsV1.model_validate(current.settings).model_dump(mode="json")
    if normalized == current_settings:
        return current

    revision = current.revision + 1
    record = ProjectDialogSettings(
        project_id=project_id,
        revision=revision,
        settings=normalized,
        created_by=principal.user_id,
    )
    session.add(record)
    session.add(
        AuditLog(
            account_id=project.account_id,
            project_id=project_id,
            actor_id=principal.user_id,
            action="project.dialog_settings.updated",
            entity_type="project_dialog_settings",
            entity_id=project_id,
            diff={"revision": str(revision)},
        )
    )
    await session.flush()
    return record
