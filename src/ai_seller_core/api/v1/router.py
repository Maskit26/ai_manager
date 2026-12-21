from fastapi import APIRouter

from ai_seller_core.api.v1.account import router as account_router
from ai_seller_core.api.v1.agents import router as agents_router
from ai_seller_core.api.v1.billing import router as billing_router
from ai_seller_core.api.v1.channels import router as channels_router
from ai_seller_core.api.v1.dialog_settings import router as dialog_settings_router
from ai_seller_core.api.v1.dialogs import router as dialogs_router
from ai_seller_core.api.v1.knowledge import router as knowledge_router
from ai_seller_core.api.v1.llm import router as llm_router
from ai_seller_core.api.v1.members import router as members_router
from ai_seller_core.api.v1.onboarding import router as onboarding_router
from ai_seller_core.api.v1.operations import router as operations_router
from ai_seller_core.api.v1.prices import router as prices_router
from ai_seller_core.api.v1.prices import upload_router as uploads_router
from ai_seller_core.api.v1.projects import router as projects_router
from ai_seller_core.api.v1.realtime import router as realtime_router
from ai_seller_core.api.v1.scenario_templates import router as scenario_templates_router
from ai_seller_core.api.v1.schemas import COMMON_ERROR_RESPONSES
from ai_seller_core.api.v1.secrets import router as secrets_router
from ai_seller_core.api.v1.test_chats import router as test_chats_router
from ai_seller_core.api.v1.token_auth import router as token_auth_router
from ai_seller_core.api.v1.webhooks import router as webhooks_router

router = APIRouter(
    prefix="/api/v1",
    responses=COMMON_ERROR_RESPONSES,
)
router.include_router(account_router)
router.include_router(members_router)
router.include_router(onboarding_router)
router.include_router(projects_router)
router.include_router(agents_router)
router.include_router(test_chats_router)
router.include_router(operations_router)
router.include_router(dialogs_router)
router.include_router(dialog_settings_router)
router.include_router(knowledge_router)
router.include_router(prices_router)
router.include_router(uploads_router)
router.include_router(realtime_router)
router.include_router(billing_router)
router.include_router(llm_router)
router.include_router(channels_router)
router.include_router(secrets_router)
router.include_router(scenario_templates_router)
router.include_router(token_auth_router)
router.include_router(webhooks_router)
