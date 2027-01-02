import unicodedata
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from ai_seller_core.scenarios.config import ScenarioGraphValidationError, validate_scenario_graph

AGENT_CONFIG_JSON_V1_EXAMPLE: dict[str, Any] = {
    "prompt": {"text": "Answer customer questions"},
    "tone": {"style": "helpful"},
    "model_settings": {"temperature": 0.2},
    "sales_rules": {},
    "functions": {},
    "response_settings": {
        "unmatched_action": "handoff_to_operator",
        "operator_accept_timeout_seconds": 30,
        "operator_search_window_minutes": 5,
        "after_missed_action": "resume_on_unmatched",
    },
    "scenario_graph": {
        "schema_version": 1,
        "groups": [{"id": "greetings", "name": "Greetings"}],
        "scenarios": [
            {
                "id": "greeting",
                "name": "Greeting",
                "group_id": "greetings",
                "enabled": True,
                "priority": 100,
                "entry_node_id": "trigger",
                "nodes": [
                    {
                        "id": "trigger",
                        "type": "trigger",
                        "event": "message.received",
                    },
                    {
                        "id": "condition",
                        "type": "condition",
                        "match_mode": "any",
                        "conditions": [
                            {
                                "field": "event.text",
                                "operator": "text_match",
                                "match_type": "exact",
                                "value": ["hello"],
                            }
                        ],
                    },
                    {
                        "id": "reply",
                        "type": "action",
                        "action": "send_message",
                        "text_variants": ["Hello!", "Good day!"],
                    },
                    {"id": "end", "type": "end"},
                ],
                "edges": [
                    {"source": "trigger", "target": "condition"},
                    {
                        "source": "condition",
                        "target": "reply",
                        "branch": "true",
                    },
                    {
                        "source": "condition",
                        "target": "end",
                        "branch": "false",
                    },
                    {"source": "reply", "target": "end"},
                ],
            }
        ],
    },
}


class ErrorDetail(BaseModel):
    field: str
    reason: str


class ErrorBody(BaseModel):
    code: str
    message: str
    request_id: str | None = None
    details: list[ErrorDetail] | None = None


class ErrorResponse(BaseModel):
    error: ErrorBody

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "error": {
                        "code": "forbidden",
                        "message": "Insufficient permission",
                        "request_id": "f36a24a4-6ce0-4b9b-a5fb-362f248f1013",
                    }
                },
                {
                    "error": {
                        "code": "invalid_agent_config",
                        "message": "Invalid scenario_graph",
                        "request_id": "5a57a564-3840-47e2-90ca-258c07e86295",
                        "details": [
                            {
                                "field": (
                                    "config.scenario_graph.scenarios[0].nodes[2].action."
                                    "text_variants"
                                ),
                                "reason": "List must contain at least one item",
                            }
                        ],
                    }
                },
            ]
        }
    )


class AccountRead(BaseModel):
    id: UUID
    status: str

    model_config = ConfigDict(
        from_attributes=True,
        json_schema_extra={
            "examples": [
                {
                    "id": "e715f8da-7b6f-4de5-8d74-c9b727255456",
                    "status": "active",
                }
            ]
        },
    )


class ProjectListQuery(BaseModel):
    status: str | None = Field(
        default=None,
        description="Optional exact project status filter.",
    )

    model_config = ConfigDict(json_schema_extra={"examples": [{"status": "active"}]})


class ProjectRead(BaseModel):
    id: UUID
    locale: str
    timezone: str
    status: str
    currency: str | None = Field(default=None, pattern=r"^[A-Z]{3}$")

    model_config = ConfigDict(
        from_attributes=True,
        json_schema_extra={
            "examples": [
                {
                    "id": "9e1897bd-6a91-4bc2-97c3-0c0fe3157ad8",
                    "locale": "ru-RU",
                    "timezone": "Europe/Moscow",
                    "status": "active",
                }
            ]
        },
    )


class ProjectListResponse(BaseModel):
    items: list[ProjectRead]

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "items": [
                        {
                            "id": "9e1897bd-6a91-4bc2-97c3-0c0fe3157ad8",
                            "locale": "ru-RU",
                            "timezone": "Europe/Moscow",
                            "status": "active",
                        }
                    ]
                }
            ]
        }
    )


class ProjectCreateRequest(BaseModel):
    locale: str = Field(min_length=1, max_length=32)
    timezone: str = Field(min_length=1, max_length=64)
    currency: str | None = Field(default=None, pattern=r"^[A-Z]{3}$")

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={"examples": [{"locale": "ru-RU", "timezone": "Europe/Moscow"}]},
    )


class ProjectUpdateRequest(BaseModel):
    locale: str | None = Field(default=None, min_length=1, max_length=32)
    timezone: str | None = Field(default=None, min_length=1, max_length=64)
    currency: str | None = Field(default=None, pattern=r"^[A-Z]{3}$")

    model_config = ConfigDict(extra="forbid")

    @model_validator(mode="after")
    def require_update_field(self) -> "ProjectUpdateRequest":
        if self.locale is None and self.timezone is None and self.currency is None:
            raise ValueError("At least one project field must be provided")
        return self


class ProjectDeletionRead(BaseModel):
    project_id: UUID
    project_status: Literal["archived"]
    deletion_status: Literal["pending"]
    previous_status: str
    requested_at: datetime


class AccountMemberRead(BaseModel):
    user_id: UUID
    role: Literal["owner", "admin", "operator"]
    status: Literal["active", "disabled"]


class AccountMemberListResponse(BaseModel):
    items: list[AccountMemberRead]


class AccountMemberCreateRequest(BaseModel):
    user_id: UUID
    role: Literal["admin", "operator"]

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [
                {
                    "user_id": "dfe2eaf8-797b-4442-9d65-f6468751d9a8",
                    "role": "operator",
                }
            ]
        },
    )


class AccountMemberUpdateRequest(BaseModel):
    role: Literal["admin", "operator"] | None = None
    status: Literal["active", "disabled"] | None = None

    model_config = ConfigDict(extra="forbid")

    @model_validator(mode="after")
    def require_one_update_field(self) -> "AccountMemberUpdateRequest":
        if (self.role is None) == (self.status is None):
            raise ValueError("Specify exactly one of role or status")
        return self


class OnboardingAccountRequest(BaseModel):
    identity_provider: str = Field(default="bitrix", min_length=1, max_length=100)
    external_account_id: str = Field(min_length=1)
    external_owner_id: str = Field(min_length=1)

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [
                {
                    "identity_provider": "bitrix",
                    "external_account_id": "company-42",
                    "external_owner_id": "user-108",
                }
            ]
        },
    )


class OnboardingAccountRead(BaseModel):
    account_id: UUID
    owner_user_id: UUID
    owner_membership_created: bool


class AgentDraftUpdateRequest(BaseModel):
    config: dict[str, Any] = Field(
        description=(
            "Full agent configuration object. PATCH replaces the saved config; "
            "allowed keys are prompt, tone, model_settings, sales_rules, functions, "
            "response_settings, and scenario_graph (JSON v1). "
            "response_settings.operator_accept_timeout_seconds defaults to 30, "
            "operator_search_window_minutes defaults to 5, and after_missed_action "
            "defaults to resume_on_unmatched."
        ),
        examples=[AGENT_CONFIG_JSON_V1_EXAMPLE],
    )
    layout: dict[str, Any] | None = Field(
        default=None,
        description=(
            "Optional editor-only layout. Canonical schema v2 stores node positions and viewport "
            "inside each scenario ID; null or omitted preserves the saved layout, {} clears it. "
            "Legacy schema v1 may be migrated by the editor using editor-schema metadata."
        ),
    )

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [
                {
                    "config": AGENT_CONFIG_JSON_V1_EXAMPLE,
                    "layout": {
                        "schema_version": 2,
                        "scenarios": {},
                    },
                }
            ]
        },
    )


class AgentDraftValidateRequest(BaseModel):
    config: dict[str, Any] = Field(
        description=(
            "Full agent configuration object to validate without saving or publishing. "
            "Allowed keys are prompt, tone, model_settings, sales_rules, functions, "
            "response_settings, and scenario_graph (JSON v1)."
        ),
        examples=[AGENT_CONFIG_JSON_V1_EXAMPLE],
    )

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [
                {
                    "config": AGENT_CONFIG_JSON_V1_EXAMPLE,
                }
            ]
        },
    )


class AgentCompatibilityWarningRead(BaseModel):
    model_id: str | None
    node_id: str | None = None
    setting: str
    status: str
    message: str


class AgentDraftValidateResponse(BaseModel):
    valid: bool
    warnings: list[AgentCompatibilityWarningRead] = Field(default_factory=list)

    model_config = ConfigDict(
        json_schema_extra={"examples": [{"valid": True}]},
    )


class AgentEditorSchemaRead(BaseModel):
    schema_version: int
    scenario: dict[str, Any]
    nodes: list[dict[str, Any]]
    agent_fields: list[dict[str, Any]]
    rag_json_schema: dict[str, Any]
    edge: dict[str, Any]
    layout: dict[str, Any]
    definitions: dict[str, Any]
    tool_catalog: list[dict[str, Any]]
    graph_json_schema: dict[str, Any]


class AgentStateRead(BaseModel):
    id: UUID
    project_id: UUID
    status: str
    active_release_id: UUID | None
    draft_revision: int = Field(
        ge=1,
        description="Current optimistic-concurrency revision of the draft.",
    )
    draft_config: dict[str, Any] = Field(
        description="Saved agent config, including scenario_graph; excludes draft_layout.",
        examples=[AGENT_CONFIG_JSON_V1_EXAMPLE],
    )
    draft_layout: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "Editor-only layout, stored separately from config and releases. Canonical schema v2 "
            "keeps positions and viewport scoped to scenario IDs; "
            "older drafts may still contain v1."
        ),
    )

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "id": "123e4567-e89b-12d3-a456-426614174000",
                    "project_id": "123e4567-e89b-12d3-a456-426614174001",
                    "status": "active",
                    "active_release_id": "123e4567-e89b-12d3-a456-426614174002",
                    "draft_revision": 1,
                    "draft_config": AGENT_CONFIG_JSON_V1_EXAMPLE,
                    "draft_layout": {
                        "schema_version": 2,
                        "scenarios": {},
                    },
                }
            ]
        }
    )


class AgentReleaseRead(BaseModel):
    id: UUID
    project_id: UUID
    agent_id: UUID
    version: int
    snapshot: dict[str, Any] = Field(
        description="Immutable snapshot of the published agent config; excludes layout.",
        examples=[AGENT_CONFIG_JSON_V1_EXAMPLE],
    )
    created_at: datetime

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "id": "123e4567-e89b-12d3-a456-426614174002",
                    "project_id": "123e4567-e89b-12d3-a456-426614174001",
                    "agent_id": "123e4567-e89b-12d3-a456-426614174003",
                    "version": 1,
                    "snapshot": AGENT_CONFIG_JSON_V1_EXAMPLE,
                    "created_at": "2026-12-02T10:00:00Z",
                }
            ]
        }
    )


class AgentRollbackRequest(BaseModel):
    release_id: UUID

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={"examples": [{"release_id": "a8447a6b-1fc9-4e8f-a5d4-2812f3d9ce37"}]},
    )


class DialogIngressRequest(BaseModel):
    channel_id: str = Field(min_length=1, max_length=100)
    customer_id: str = Field(min_length=1, max_length=100)
    external_chat_id: str = Field(min_length=1, max_length=200)
    external_message_id: str | None = Field(default=None, max_length=200)
    text: str = Field(min_length=1, max_length=20_000)

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [
                {
                    "channel_id": "max-channel-1",
                    "customer_id": "customer-42",
                    "external_chat_id": "chat-42",
                    "external_message_id": "message-9001",
                    "text": "Hello, I need help with an order.",
                }
            ]
        },
    )


class DialogTextRequest(BaseModel):
    text: str = Field(min_length=1, max_length=20_000)

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={"examples": [{"text": "Please check this order."}]},
    )


class DialogEscalationFinishResponse(BaseModel):
    dialog_id: str
    escalation_id: str
    status: Literal["resolved"]
    operation_id: str
    delivery_status: Literal["queued"]

    model_config = ConfigDict(extra="forbid")


class DialogRead(BaseModel):
    id: str
    project_id: str
    channel_id: str
    customer_id: str
    customer_record_id: str | None = None
    external_chat_id: str
    release_id: str
    state: Literal["active", "closed"]
    automation_paused: bool
    last_activity_at: datetime
    created_at: datetime
    updated_at: datetime

    model_config = ConfigDict(from_attributes=True, extra="forbid")


class DialogListResponse(BaseModel):
    items: list[DialogRead]
    next_cursor: str | None

    model_config = ConfigDict(extra="forbid")


class DialogMessageRead(BaseModel):
    id: str
    session_id: str
    role: Literal["user", "assistant", "operator", "system"]
    content: dict[str, Any]
    delivery_status: Literal[
        "received",
        "pending",
        "sending",
        "sent",
        "retrying",
        "delivery_unknown",
        "failed",
        "not_required",
    ]
    created_at: datetime

    model_config = ConfigDict(from_attributes=True, extra="forbid")


class DialogMessagePageResponse(BaseModel):
    items: list[DialogMessageRead]
    next_cursor: str | None
    last_read_message_id: str | None = None

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [{"items": [], "next_cursor": None}],
        },
    )


class DialogIngressAccepted(BaseModel):
    status: Literal["accepted"]
    event_id: str | None
    duplicate: bool

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [
                {
                    "status": "accepted",
                    "event_id": "e7df7007-05eb-437b-98b2-3519d2c0146a",
                    "duplicate": False,
                }
            ]
        },
    )


class DialogWriteAccepted(BaseModel):
    status: Literal["accepted"]
    job_id: str


class EscalationClaimed(BaseModel):
    status: Literal["claimed"]
    escalation_id: str
    dialog_id: str


class EscalationRead(BaseModel):
    id: str
    dialog_id: str
    project_id: str
    reason: str
    summary: str
    assignee_membership_id: str | None
    status: Literal["open", "searching", "missed", "resolved"]
    sla_deadline: datetime | None
    offer_count: int
    offer_expires_at: datetime | None
    missed_at: datetime | None
    created_at: datetime
    updated_at: datetime


class EscalationListResponse(BaseModel):
    items: list[EscalationRead]
    next_cursor: str | None

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [
                {
                    "status": "accepted",
                    "job_id": "88e9c2ca-993b-4ce8-8655-323c7ae8f86c",
                }
            ]
        },
    )


class BillingPeriodRead(BaseModel):
    code: str
    months: int
    amount: Decimal
    currency: str
    dancoin_grant_amount: Decimal


class BillingPlanRead(BaseModel):
    id: UUID
    code: str
    version: int
    name: str
    included_agents: int | None
    max_agents: int | None
    features: dict[str, bool]
    limits: dict[str, int | None]
    billing_periods: list[BillingPeriodRead]


class DancoinPackageRead(BaseModel):
    id: UUID
    code: str
    version: int
    name: str
    dancoin_amount: Decimal
    price_amount: Decimal
    currency: str


class BillingPlansResponse(BaseModel):
    plans: list[BillingPlanRead]
    dancoin_packages: list[DancoinPackageRead]

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "plans": [
                        {
                            "id": "9e1897bd-6a91-4bc2-97c3-0c0fe3157ad8",
                            "code": "standard",
                            "version": 1,
                            "name": "Standard",
                            "included_agents": 2,
                            "max_agents": 5,
                            "features": {"llm_calls_enabled": True},
                            "limits": {"max_projects": 3},
                            "billing_periods": [
                                {
                                    "code": "monthly",
                                    "months": 1,
                                    "amount": "12.00",
                                    "currency": "USD",
                                    "dancoin_grant_amount": "10.00",
                                }
                            ],
                        }
                    ],
                    "dancoin_packages": [],
                }
            ]
        }
    )


class BillingPendingChangeRead(BaseModel):
    tariff_plan_id: UUID
    billing_period_code: str
    effective_at: datetime
    status: Literal["awaiting_payment", "paid"]


class BillingSubscriptionRead(BaseModel):
    id: UUID
    tariff_plan_id: UUID
    tariff_plan_code: str
    tariff_plan_name: str
    status: str
    current_period_start: datetime
    current_period_end: datetime | None
    grace_until: datetime | None
    pending_change: BillingPendingChangeRead | None


class BillingEntitlementsRead(BaseModel):
    subscription_status: str | None
    current_period_end: datetime | None
    grace_until: datetime | None
    features: dict[str, bool]
    limits: dict[str, int | None]
    available_dancoin: Decimal
    included_agents: int
    max_agents: int | None


class BillingSubscriptionResponse(BaseModel):
    subscription: BillingSubscriptionRead | None
    entitlements: BillingEntitlementsRead

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "subscription": {
                        "id": "6f3a5d9c-91b5-48a5-baaa-1569ffcc4188",
                        "tariff_plan_id": "9e1897bd-6a91-4bc2-97c3-0c0fe3157ad8",
                        "tariff_plan_code": "standard",
                        "tariff_plan_name": "Standard",
                        "status": "active",
                        "current_period_start": "2026-01-01T00:00:00Z",
                        "current_period_end": "2026-02-01T00:00:00Z",
                        "grace_until": None,
                        "pending_change": None,
                    },
                    "entitlements": {
                        "subscription_status": "active",
                        "current_period_end": "2026-02-01T00:00:00Z",
                        "grace_until": None,
                        "features": {"llm_calls_enabled": True},
                        "limits": {"max_projects": 3},
                        "available_dancoin": "10.00",
                        "included_agents": 2,
                        "max_agents": 5,
                    },
                }
            ]
        }
    )


class DancoinBalanceRead(BaseModel):
    grant_balance: Decimal
    purchased_balance: Decimal
    reserved_grant: Decimal
    reserved_purchased: Decimal
    debt_balance: Decimal
    available: Decimal


class DancoinTransactionRead(BaseModel):
    id: UUID
    type: str
    source: str | None
    amount: Decimal
    balance_after: Decimal
    occurred_at: datetime


class DancoinResponse(BaseModel):
    balance: DancoinBalanceRead
    transactions: list[DancoinTransactionRead]
    next_cursor: str | None

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "balance": {
                        "grant_balance": "10.00",
                        "purchased_balance": "5.00",
                        "reserved_grant": "0.00",
                        "reserved_purchased": "0.00",
                        "debt_balance": "0.00",
                        "available": "15.00",
                    },
                    "transactions": [],
                    "next_cursor": None,
                }
            ]
        }
    )


class SubscriptionChangeRequest(BaseModel):
    tariff_plan_id: UUID
    billing_period_code: str = Field(min_length=1, max_length=100)

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [
                {
                    "tariff_plan_id": "9e1897bd-6a91-4bc2-97c3-0c0fe3157ad8",
                    "billing_period_code": "annual",
                }
            ]
        },
    )


class SubscriptionChangeResponse(BaseModel):
    status: Literal["scheduled"]
    tariff_plan_id: UUID
    billing_period_code: str
    effective_at: datetime

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "status": "scheduled",
                    "tariff_plan_id": "9e1897bd-6a91-4bc2-97c3-0c0fe3157ad8",
                    "billing_period_code": "annual",
                    "effective_at": "2026-02-01T00:00:00Z",
                }
            ]
        }
    )


class CheckoutRequest(BaseModel):
    tariff_plan_id: UUID
    billing_period_code: str = Field(min_length=1, max_length=100)

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [
                {
                    "tariff_plan_id": "9e1897bd-6a91-4bc2-97c3-0c0fe3157ad8",
                    "billing_period_code": "monthly",
                }
            ]
        },
    )


class DancoinPurchaseRequest(BaseModel):
    package_id: UUID

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={"examples": [{"package_id": "e715f8da-7b6f-4de5-8d74-c9b727255456"}]},
    )


class CheckoutResponse(BaseModel):
    invoice_id: UUID
    invoice_number: str
    payment_id: UUID
    provider: str
    payment_status: str
    amount: Decimal
    currency: str

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "invoice_id": "6f3a5d9c-91b5-48a5-baaa-1569ffcc4188",
                    "invoice_number": "INV-4F6F5E9A",
                    "payment_id": "88e9c2ca-993b-4ce8-8655-323c7ae8f86c",
                    "provider": "fake",
                    "payment_status": "pending",
                    "amount": "12.00",
                    "currency": "USD",
                }
            ]
        }
    )


class RefundRequestBody(BaseModel):
    payment_id: UUID
    reason: str = Field(min_length=1, max_length=1000)

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [
                {
                    "payment_id": "e715f8da-7b6f-4de5-8d74-c9b727255456",
                    "reason": "Payment was duplicated.",
                }
            ]
        },
    )

    @field_validator("reason")
    @classmethod
    def require_nonblank_reason(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("Refund reason must not be blank")
        return normalized


class RefundRequestRead(BaseModel):
    id: UUID
    payment_id: UUID
    status: Literal["pending"]
    created_at: datetime

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "id": "6f3a5d9c-91b5-48a5-baaa-1569ffcc4188",
                    "payment_id": "88e9c2ca-993b-4ce8-8655-323c7ae8f86c",
                    "status": "pending",
                    "created_at": "2026-01-01T00:00:00Z",
                }
            ]
        }
    )


class InvoiceRead(BaseModel):
    id: UUID
    number: str
    purchase_type: str
    status: str
    total: Decimal
    currency: str
    period_start: datetime | None
    period_end: datetime | None
    created_at: datetime


class InvoicePageResponse(BaseModel):
    items: list[InvoiceRead]
    next_cursor: str | None

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "items": [],
                    "next_cursor": None,
                }
            ]
        }
    )


class UsageRecordRead(BaseModel):
    id: UUID
    project_id: UUID | None
    metric: str
    quantity: Decimal
    unit: str
    input_tokens: int | None
    output_tokens: int | None
    model_id: str | None
    price_version: int | None
    dancoin_cost: Decimal
    period_start: datetime
    period_end: datetime | None
    occurred_at: datetime


class UsagePageResponse(BaseModel):
    items: list[UsageRecordRead]
    next_cursor: str | None

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "items": [],
                    "next_cursor": None,
                }
            ]
        }
    )


class LlmModelRead(BaseModel):
    model_id: str
    version: int
    name: str
    input_price_per_1k: Decimal
    output_price_per_1k: Decimal
    long_context_threshold_tokens: int | None
    long_context_input_price_per_1k: Decimal | None
    long_context_output_price_per_1k: Decimal | None
    capabilities: dict[str, Any]
    provider_metadata: dict[str, Any]


class LlmAdminModelRead(LlmModelRead):
    is_active: bool


class LlmAdminModelsResponse(BaseModel):
    items: list[LlmAdminModelRead]


class LlmModelPricingUpdateRequest(BaseModel):
    model_id: str
    input_price_per_1k: Decimal
    output_price_per_1k: Decimal
    long_context_threshold_tokens: int | None = None
    long_context_input_price_per_1k: Decimal | None = None
    long_context_output_price_per_1k: Decimal | None = None


class LlmModelCapabilitiesUpdateRequest(BaseModel):
    model_id: str
    capabilities: dict[str, Any]


class LlmModelsResponse(BaseModel):
    items: list[LlmModelRead]

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "items": [
                        {
                            "model_id": "example-model",
                            "version": 1,
                            "name": "Example model",
                            "input_price_per_1k": "0.00100000",
                            "output_price_per_1k": "0.00200000",
                            "long_context_threshold_tokens": None,
                            "long_context_input_price_per_1k": None,
                            "long_context_output_price_per_1k": None,
                            "capabilities": {},
                        }
                    ]
                }
            ]
        }
    )


class LlmModelsSyncResponse(BaseModel):
    items: list[LlmModelRead]
    created_count: int
    activated_count: int
    pending_count: int = 0


class ProviderModelRead(BaseModel):
    model_id: str
    name: str
    provider_metadata: dict[str, Any] | None = None


class ProviderModelsResponse(BaseModel):
    items: list[ProviderModelRead]


class ScenarioTemplateCreateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    description: str | None = None
    template_type: Literal["agent", "scenario", "skill"] = "scenario"

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("Template name must not be empty")
        return normalized

    model_config = ConfigDict(extra="forbid")


class ScenarioTemplateUpdateRequest(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=200)
    description: str | None = None

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        normalized = value.strip()
        if not normalized:
            raise ValueError("Template name must not be empty")
        return normalized

    @model_validator(mode="after")
    def validate_patch(self) -> "ScenarioTemplateUpdateRequest":
        if not self.model_fields_set:
            raise ValueError("At least one template field must be provided")
        if "name" in self.model_fields_set and self.name is None:
            raise ValueError("Template name cannot be null")
        return self

    model_config = ConfigDict(extra="forbid")


class ScenarioTemplateVersionCreateRequest(BaseModel):
    payload: dict[str, Any] | None = None
    scenario_graph: dict[str, Any] | None = None
    kind: Literal["single", "bundle"] = "single"

    @model_validator(mode="after")
    def validate_payload(self) -> "ScenarioTemplateVersionCreateRequest":
        if (self.payload is None) == (self.scenario_graph is None):
            raise ValueError("Provide exactly one of payload or scenario_graph")
        if self.scenario_graph is not None:
            try:
                validate_scenario_graph(self.scenario_graph)
            except ScenarioGraphValidationError as error:
                raise ValueError(f"Invalid scenario_graph: {error}") from error
        return self

    model_config = ConfigDict(extra="forbid")


class ScenarioTemplatePublishRequest(BaseModel):
    version: int = Field(gt=0)

    model_config = ConfigDict(extra="forbid")


class ScenarioTemplateInstallRequest(BaseModel):
    template_id: UUID
    version: int = Field(gt=0)
    confirm_replace: bool = False

    model_config = ConfigDict(extra="forbid")


class ScenarioTemplateRead(BaseModel):
    id: UUID
    template_type: Literal["agent", "scenario", "skill"]
    scope: Literal["platform", "project"]
    project_id: UUID | None
    name: str
    description: str | None
    created_at: datetime
    updated_at: datetime

    model_config = ConfigDict(from_attributes=True)


class ScenarioTemplateVersionRead(BaseModel):
    id: UUID
    template_id: UUID
    version: int
    template_type: Literal["agent", "scenario", "skill"]
    payload: dict[str, Any]
    scenario_graph: dict[str, Any]
    kind: Literal["single", "bundle"]
    status: Literal["draft", "published"]
    created_at: datetime
    published_at: datetime | None

    model_config = ConfigDict(from_attributes=True)


class ScenarioTemplateListResponse(BaseModel):
    items: list[ScenarioTemplateRead]

    model_config = ConfigDict(extra="forbid")


class ScenarioTemplateDetailResponse(BaseModel):
    template: ScenarioTemplateRead
    versions: list[ScenarioTemplateVersionRead]

    model_config = ConfigDict(extra="forbid")


class ScenarioTemplateInstallationRead(BaseModel):
    installation_id: UUID
    project_id: UUID
    agent_id: UUID
    source_template_id: UUID
    source_version: int
    template_type: Literal["agent", "scenario", "skill"]
    copied_entity_ids: list[str]
    copied_scenario_ids: list[str]
    installed_at: datetime

    model_config = ConfigDict(from_attributes=True)


COMMON_ERROR_RESPONSES: dict[int, dict[str, Any]] = {
    400: {"model": ErrorResponse, "description": "Некорректный запрос."},
    401: {"model": ErrorResponse, "description": "Требуется аутентификация."},
    402: {"model": ErrorResponse, "description": "Недостаточно средств или нет доступа по тарифу."},
    403: {"model": ErrorResponse, "description": "Недостаточно прав или разрешений токена."},
    404: {"model": ErrorResponse, "description": "Ресурс не найден или недоступен."},
    408: {"model": ErrorResponse, "description": "Истекло время приёма данных."},
    409: {"model": ErrorResponse, "description": "Конфликт ревизии или текущего состояния."},
    410: {"model": ErrorResponse, "description": "Срок действия ресурса истёк."},
    413: {"model": ErrorResponse, "description": "Превышен размер запроса или квота."},
    415: {"model": ErrorResponse, "description": "Неподдерживаемый тип содержимого."},
    422: {"model": ErrorResponse, "description": "Ошибка проверки полей запроса."},
    428: {
        "model": ErrorResponse,
        "description": "Требуется заголовок If-Match с ревизией ресурса.",
    },
    429: {
        "model": ErrorResponse,
        "description": "Превышен лимит запросов.",
        "headers": {
            "Retry-After": {
                "description": "Рекомендуемая пауза перед повтором в секундах, если задана.",
                "schema": {"type": "integer", "minimum": 1},
            },
        },
    },
    500: {"model": ErrorResponse, "description": "Внутренняя ошибка сервера."},
    503: {"model": ErrorResponse, "description": "Сервис временно недоступен или не настроен."},
}


class ContextRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    external_user_id: str = Field(min_length=1, max_length=255)
    external_chat_id: str = Field(min_length=1, max_length=200)

    @field_validator("external_user_id", "external_chat_id")
    @classmethod
    def safe_identifier(cls, value: str) -> str:
        if value != value.strip() or any(unicodedata.category(c) == "Cc" for c in value):
            raise ValueError("Invalid external identifier")
        return value


class ConsentRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    version: str
    text: str
    format: Literal["plain_text"] = "plain_text"


class CollectionSettingsRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    configured: bool
    revision: int = Field(ge=1)
    schema_version: Literal["contacts-v1"]
    phone_default_region: str | None
    consent: ConsentRead | None


class ContextRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    context_token: str
    expires_at: datetime
    collection_id: str


class FormFieldRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: Literal["name", "phone", "email"]
    required: bool
    max_length: int
    min_length: int | None = None
    format: Literal["phone", "email"] | None = None
    skip_action: Literal["skip"] | None = None
    skip_label: str | None = None


class FormConsentRead(ConsentRead):
    required: Literal[True]


class FormRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    schema_version: Literal["contacts-v1"]
    schema_revision: int = Field(ge=1)
    fields: list[FormFieldRead]
    phone_default_region: str | None
    consent: FormConsentRead


class CollectionActionRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["skip", "skip_form"]
    label: str


class CollectionRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    collection_id: str
    status: Literal["pending", "collecting", "completed", "skipped"]
    next_field: Literal["name", "phone", "email", "consent"] | None
    revision: int = Field(ge=1)
    form: FormRead = Field(alias="schema")
    question: str | None
    actions: list[CollectionActionRead]


class CustomerCollectionConsent(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    version: str = Field(min_length=1, max_length=100)
    accepted: bool


class CustomerCollectionSubmit(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    name: str = Field(max_length=1024)
    phone: str = Field(max_length=64)
    email: str | None = Field(max_length=254)
    consent: CustomerCollectionConsent


class CustomerCollectionSkip(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class CustomerCollectionReceipt(BaseModel):
    model_config = ConfigDict(extra="forbid")
    collection_id: str
    status: Literal["pending", "collecting", "completed", "skipped"]
    next_field: Literal["name", "phone", "email", "consent"] | None
    revision: int = Field(ge=1)


class CustomerMessageReferenceRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    session_id: str
    message_id: str


class CustomerSummaryFactRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    need_id: str
    origin: Literal["buyer", "ai", "confirmation"]
    text: str
    parameters: dict[str, str | int | float | bool | None] = Field(default_factory=dict)
    source_messages: list[CustomerMessageReferenceRead] = Field(default_factory=list)
    source_options: list[str] = Field(default_factory=list)


class CustomerNeedRead(BaseModel):
    revision: int = 1
    model_config = ConfigDict(extra="forbid")
    id: str
    status: Literal["active", "resolved", "closed"]
    description: str
    facts: list[CustomerSummaryFactRead] = Field(default_factory=list)


class CustomerBusinessSummaryRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    needs: list[CustomerNeedRead] = Field(default_factory=list)
    additional_questions: list[CustomerSummaryFactRead] = Field(default_factory=list)
    shown_options: list[CustomerSummaryFactRead] = Field(default_factory=list)
    selections: list[CustomerSummaryFactRead] = Field(default_factory=list)
    confirmed_results: list[CustomerSummaryFactRead] = Field(default_factory=list)


class CustomerIdentityRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    channel_type: str
    external_user_id: str | None = None
    verification_status: Literal["unverified", "verified"]
    verified_at: datetime | None = None


class CustomerCollectionStateRead(BaseModel):
    session_id: str
    dialog_generation: int
    model_config = ConfigDict(extra="forbid")
    id: str
    identity_id: str
    channel_id: str
    status: Literal["pending", "collecting", "completed", "skipped"]
    next_field: Literal["name", "phone", "email", "consent"] | None
    revision: int
    consent_version: str
    consent_accepted_at: datetime | None = None
    completed_at: datetime | None = None
    skipped_at: datetime | None = None


class CustomerListItemRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    project_id: str
    display_name: str | None
    contacts_visible: bool
    channel_types: list[str]
    dialog_count: int
    lead_count: int
    last_activity_at: datetime | None
    created_at: datetime
    updated_at: datetime


class CustomerListResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")
    items: list[CustomerListItemRead]
    next_cursor: str | None


class CustomerLeadItemRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    product_id: str | None
    quantity: Decimal
    product_snapshot: dict[str, Any]


class CustomerLeadStatusPatch(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    status: Literal["new", "in_progress", "completed", "cancelled"]


class CustomerLeadStatusChangeRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    revision: int
    from_status: Literal["new", "in_progress", "completed", "cancelled"]
    to_status: Literal["new", "in_progress", "completed", "cancelled"]
    actor_id: str
    actor_role: Literal["owner", "admin", "operator"]
    origin: Literal["staff"] = "staff"
    created_at: datetime


class CustomerLeadRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    project_id: str
    customer_id: str | None
    session_id: str
    status: str
    revision: int
    customer_confirmed: bool
    consent_given: bool
    confirmation_source: Literal["stored_flag", "button", "text"] | None = None
    confirmation_proof: dict[str, Any] | None = None
    proposal_id: str | None = None
    need_id: str | None = None
    channel_id: str | None = None
    customer_url: str | None = None
    messages_url: str
    status_history: list[CustomerLeadStatusChangeRead] = Field(default_factory=list)
    items: list[CustomerLeadItemRead]
    created_at: datetime
    updated_at: datetime


class CustomerLeadListResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")
    items: list[CustomerLeadRead]
    next_cursor: str | None


class CustomerPreparedResultRead(BaseModel):
    confirmation_state: str = "awaiting_presentation"
    need: str = Field(min_length=1, max_length=4000)
    items: list[dict[str, Any]] = Field(default_factory=list, max_length=50)
    lead_id: str | None = None
    model_config = ConfigDict(extra="forbid")
    id: str
    revision: int
    status: Literal["pending", "confirmed", "cancelled", "expired"]
    session_id: str
    expires_at: datetime


class CustomerCardRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    project_id: str
    revision: int
    profile: dict[str, Any] | None
    contacts_visible: bool
    consent_status: str
    consent_version: str | None
    identities: list[CustomerIdentityRead]
    collections: list[CustomerCollectionStateRead]
    summary: CustomerBusinessSummaryRead
    prepared_results: list[CustomerPreparedResultRead]
    dialog_count: int
    lead_count: int
    dialogs_url: str
    leads_url: str
    created_at: datetime
    updated_at: datetime


class CustomerCapacityPackageRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    slots: Literal[50] = 50
    price_dancoin: Literal["100"] = "100"
    expires_at: None = None


class CustomerCapacityRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    used: int
    base_limit: Literal[50] = 50
    purchased_packages: int
    purchased_slots: int
    effective_limit: int
    available_slots: int
    package: CustomerCapacityPackageRead = Field(default_factory=CustomerCapacityPackageRead)
    revision: int


class CustomerCapacityPurchaseCommand(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class CustomerCapacityPurchaseRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    slots: Literal[50] = 50
    charged_dancoin: Literal["100"] = "100"
    expires_at: None = None
    capacity_revision: int
    effective_limit: int


class LeadProposalActionRead(BaseModel):
    id: Literal["confirm", "reject"]
    label: str
    payload: str

    model_config = ConfigDict(extra="forbid")


class BuyerLeadProposalRead(BaseModel):
    confirmation_state: str = "awaiting_presentation"
    lead_id: str | None = None
    proposal_id: str
    revision: int
    status: Literal["pending", "confirmed", "cancelled", "expired"]
    need: str
    items: list[dict[str, Any]]
    parameters: dict[str, Any]
    expires_at: datetime
    question: str
    actions: list[LeadProposalActionRead]

    model_config = ConfigDict(extra="forbid")


class BuyerLeadActionCommand(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    payload: str = Field(pattern=r"^(lc|lr):[A-Za-z0-9_-]{32}$")


class BuyerLeadActionReceipt(BaseModel):
    model_config = ConfigDict(extra="forbid")
    proposal_id: str | None
    revision: int | None
    status: Literal["pending", "confirmed", "cancelled", "expired", "not_current"]
    lead_id: str | None = None
    reason: str | None = None
