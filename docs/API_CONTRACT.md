# API Contract — draft

**Status:** черновик для согласования  
**Версия документа:** 0.1  
**Основа:** Часть 4 `BACKEND_MVP_TZ.md`, API billing из Части 2.5, текущие auth, persistence и dialog services.

Этот документ фиксирует предлагаемый внешний контракт API. Маршруты и поля, помеченные **TBD**, требуют согласования до реализации соответствующего endpoint. API не должен дублировать бизнес-правила сервисного слоя.

## 1. Принятые решения и границы

### Подтверждено

- До переноса на сервер интеграционные проверки выполняются с fake-провайдерами.
- Рабочая БД проекта — серверная PostgreSQL. Интеграционные тесты используют временные изолированные схемы; общую схему не очищают и не пересоздают. Миграции применяются к серверной БД после успешной изолированной проверки.
- Для первого серверного smoke test подключается реальный MAX; если подключение невозможно — Telegram. Входящие сообщения должны пройти до обработки worker-ом.
- На первом серверном smoke test LLM и Meilisearch допускаются fake; фактическая отправка ответа в мессенджер не является критерием прохождения.
- API для фронта и webhook мессенджера входят в интерфейс диалогов.
- Real-time транспорт для фронта — WebSocket.
- Первичное создание account и owner выполняется через отдельный защищённый server-to-server onboarding API. Его credential не передаётся браузеру.
- Быстрые чтения и короткие операции с БД выполняются непосредственно HTTP API. В фоновые задания выносятся долгие операции, прежде всего обработка входящего сообщения.

### Не входит в первоначальную проверку

- Публичный web-widget API.
- Реальная отправка сообщений из backend в MAX/Telegram.
- Реальные LLM/Meilisearch во время локальных проверок до переноса на сервер.
- CRM и другие внешние интеграции.

Реальное подключение MAX, а при необходимости Telegram, является следующим deployment-шагом, а не утверждением, что такие адаптеры уже реализованы.

## 2. Общие правила HTTP API

- Базовый префикс: `/api/v1`.
- Формат запросов и ответов: JSON, UTF-8. Webhook payload сначала проверяется адаптером соответствующего провайдера.
- Идентификаторы backend-ресурсов передаются как UUID. Время — RFC 3339 в UTC.
- `account_id` для обычных tenant-facing запросов берётся из проверенного principal. Клиент не может выбрать или переопределить tenant через body, query или произвольный header.
- Защищённые ответы не содержат credentials, токены провайдеров или секреты каналов. Секреты, если endpoint их принимает, показываются только при создании/обновлении и никогда не возвращаются при чтении.
- Health endpoints могут оставаться вне `/api/v1`.

### Синхронный запрос или фоновая задача

**Синхронно** отвечают запросы, которые быстро завершаются работой с backend DB:

- получение списка проектов, участников, диалогов, сообщений и статусов;
- чтение истории с пагинацией;
- короткое создание или изменение ресурса, если для него не требуется внешняя/длительная операция.

**Асинхронно** выполняются операции, которые могут долго ждать worker, LLM, обработчик файла или внешний provider:

- обработка входящего сообщения;
- длительный импорт/разбор документа;
- операции, выполняемые отдельным background worker.

Для асинхронного запроса API сначала фиксирует данные и durable job в PostgreSQL, затем возвращает `202 Accepted`. Durable job — это сохранённая в БД задача, которую worker может забрать после перезапуска сервиса. HTTP-запрос не ждёт выполнения workflow.

### DB-сессия запроса и сессия диалога — разные понятия

Каждый HTTP handler, которому нужна БД, получает короткоживущую SQLAlchemy `AsyncSession` через request dependency. Она используется для чтения или короткой транзакции и закрывается после HTTP-запроса. Поэтому быстрый `GET /dialogs` также открывает DB-сессию, чтобы прочитать данные.

`DialogSession` — отдельная долговечная сущность, представляющая разговор с клиентом. `GET /dialogs` читает её, но не создаёт и не изменяет. По действующему правилу ТЗ жизненным циклом `DialogSession` владеет только Dialog Worker; API передаёт ему durable job для операций, требующих создания/возобновления сессии. Таким образом, API использует DB-сессии, но не становится вторым владельцем жизненного цикла клиентских диалогов.

### Фабрика DB-сессий и process lifecycle

`AsyncEngine`, `SessionFactory` и `get_session()` определены в общей инфраструктуре `persistence/base.py`. FastAPI-приложение и CLI фонового Worker запускают `database_lifespan()` каждый в своём процессе. Если API и Worker — разные процессы, у каждого свой экземпляр engine и фабрики в памяти; они используют общую реализацию и настройки подключения к PostgreSQL, а не передают друг другу Python-объекты сессий.

FastAPI получает request-scoped `AsyncSession` через `get_session()` и закрывает её в конце запроса. Worker получает отдельную task-scoped `AsyncSession` из своей фабрики на время операции и закрывает её после неё. DB-сессия API никогда не передаётся worker-у, и worker не управляет её lifecycle.

### Формат успешного ответа

- `200 OK` — синхронное чтение или изменение с телом ответа.
- `201 Created` — синхронно созданный ресурс.
- `202 Accepted` — запрос принят и сохранён для фоновой обработки; форма ответа задаётся endpoint. Обычно это `operation_id`, но catalog/knowledge reindex возвращают доменный ресурс поколения с `id`/`job_id`.
- `204 No Content` — успешная операция без тела ответа.

## 3. Аутентификация и авторизация

### Пользовательский API

Защищённые endpoints принимают:

```http
Authorization: Bearer <access-token>
```

Backend является единственным issuer пользовательских access JWT. Токен подписывается RS256; обязательны `kid`, `iss=ai-manager-api`, `aud=ai-manager-api`, `iat`, `nbf`, `exp`, `sub`, `account_id` и `scopes`. Access TTL — не более 15 минут. `sub` — внешний immutable ID пользователя Bitrix; `account_id` — canonical backend UUID. `sub` разрешается через identity mapping; затем backend проверяет действующий membership и роль. Неизвестный или неоднозначный `sub` и отсутствие membership отклоняются. Fallback на email/name запрещён.

`sub` — непустая строка с immutable внешним ID пользователя Bitrix (например, строковое представление `b_user.ID`). Backend разрешает её через `(identity_provider='bitrix', external_user_id=sub)` в `user_identities`. Формат UUID обязателен для внутренних идентификаторов, включая `account_id`, но не для `sub`.

Tenant-facing доступ проверяет одновременно scope, роль, принадлежность ресурса к account и, для диалога, право пользователя на конкретный диалог. Для operator сохраняется проверка назначения на диалог, если она требуется текущей access policy.

### Первичный onboarding

Endpoint:

```http
POST /api/v1/internal/onboarding/accounts
Authorization: Bearer <AUTH_EXCHANGE_SERVER_CREDENTIAL>
Idempotency-Key: <key>
```

Он создаёт account, backend user, Bitrix identity mapping и initial owner membership. Endpoint напрямую проверяет `AUTH_EXCHANGE_SERVER_CREDENTIAL`; пользовательский JWT не принимается. Отдельный S2S JWT для этого вызова не выпускается.

Тело содержит `identity_provider` (по умолчанию `bitrix`), `external_account_id` и `external_owner_id`. Успешный ответ (`200`) содержит canonical `account_id`, `owner_user_id` и `owner_membership_created`. Повтор с тем же ключом и телом возвращает сохранённый результат.

### Получение и обновление access-токена

Bitrix BFF использует `AUTH_EXCHANGE_SERVER_CREDENTIAL`, заранее установленный в конфигурации backend и серверной конфигурации Bitrix. Он должен содержать не менее 32 символов и никогда не передаётся браузеру. Backend проверяет этот credential напрямую на защищённых серверных endpoints; отдельный endpoint обмена и отдельный S2S JWT не нужны.

После проверки Bitrix-сессии BFF вызывает user authorization endpoint с серверным credential:

```http
POST /api/v1/auth/authorization
Authorization: Bearer <AUTH_EXCHANGE_SERVER_CREDENTIAL>
Content-Type: application/json
```

```json
{
  "identity_provider": "bitrix",
  "external_user_id": "145",
  "account_id": null
}
```

`/auth/authorization` напрямую проверяет `AUTH_EXCHANGE_SERVER_CREDENTIAL`; `identity_provider` ограничен значением `bitrix`, `external_user_id` — непустая строка. Backend находит пользователя только по `(identity_provider, external_user_id)`. Если mapping отсутствует или неоднозначен, возвращается `404`; если нет активного membership — `403`. При одном активном аккаунте он выбирается автоматически. Если аккаунтов несколько и `account_id` не передан, возвращается `200` со статусом `account_selection_required` и массивом доступных `{account_id, role}`. При повторном запросе переданный UUID должен иметь активное membership пользователя, иначе возвращается `403`. Отсутствующий или неверный `AUTH_EXCHANGE_SERVER_CREDENTIAL` возвращает `401`.

Ответ при выборе аккаунта:

```json
{
  "status": "account_selection_required",
  "accounts": [
    {"account_id": "d782c4bd-7ee6-438a-9c38-0d7b708ae246", "role": "owner"}
  ]
}
```

Успешная авторизация пользователя возвращает в JSON access-токен (`access_token`, `token_type`, `expires_in`, `account_id`), например:

```json
{
  "status": "authenticated",
  "access_token": "<RS256-access-token>",
  "token_type": "Bearer",
  "expires_in": 900,
  "account_id": "d782c4bd-7ee6-438a-9c38-0d7b708ae246"
}
```

Refresh-токен передаётся только cookie `refresh_token` с атрибутами `HttpOnly; Secure; SameSite=Lax`, `Path=/api/v1/auth` и сроком 30 дней. Backend использует `JWT_PRIVATE_KEY` и `JWT_ACTIVE_KID` для подписи; соответствующий публичный ключ должен присутствовать в `JWT_PUBLIC_KEYS`.

```http
POST /api/v1/auth/refresh
Cookie: refresh_token=<opaque-token>
```

Refresh endpoint принимает токен только из cookie, выполняет ротацию, повторно читает identity и активную роль из БД и выдаёт JSON-ответ того же формата, что и успешная `/auth/authorization`, с актуальными scopes; новая refresh cookie устанавливается в `Set-Cookie`. Сам refresh-токен в JSON не возвращается. В БД хранится только SHA-256 hash refresh-токена, его family ID, identity/user/account IDs и состояние срока/отзыва. Повторное предъявление отозванного токена отзывает всю family; отсутствующий, истёкший или повторно использованный токен отклоняется с `401`. При отсутствии активного membership refresh-семейство отзывается и возвращается `403`.

Для переключения аккаунта клиент отправляет `POST /api/v1/auth/switch-account` с телом `{ "account_id": "<uuid>" }` и текущей refresh cookie. Backend проверяет активное членство в целевом аккаунте, отзывает прежнюю refresh-family и выдаёт новую пару токенов. Если membership отсутствует, возвращается `403`, а текущая сессия сохраняется.

### Webhooks

MAX webhook не использует пользовательский JWT. MAX подключается через `POST /api/v1/projects/{project_id}/channels/max/connect` от имени менеджера проекта с правом `projects:write`:

```json
{
  "bot_access_token": "<MAX bot access token>"
}
```

Backend проверяет токен через MAX `GET /me`, создаёт канал `max:{bot_id}`, шифрует bot token и генерирует отдельный webhook secret. Затем он регистрирует подписку MAX на `message_created` и `message_callback`, передавая callback URL и secret в `POST /subscriptions`. Ответ содержит `channel_id`, сведения о боте, `webhook_url` и `connected`.

Для запроса обязателен заголовок `Idempotency-Key`. Повтор с тем же ключом и тем же bot token возвращает сохранённый результат; тот же ключ с другим проектом или токеном возвращает `409`.

Для подключения необходимо настроить `PUBLIC_API_BASE_URL` — публичный HTTPS origin на порту 443, доступный MAX, и `SECRET_ENCRYPTION_KEY` для шифрования учётных данных. При ошибке регистрации канал сохраняется без отметки об успешной подписке; повторный вызов connect повторно регистрирует подписку с тем же webhook secret.

Endpoint `POST /api/v1/webhooks/max/{project_id}/{channel_id}` проверяет заголовок `X-Max-Bot-Api-Secret` и находит канал в рамках проекта. Webhook secret хранится зашифрованным для повторной регистрации MAX и отдельно в виде PBKDF2-хэша для проверки входящих запросов.

### Scopes и роли

Backend сам вычисляет scopes по актуальной роли при выдаче и обновлении токена. При обработке каждого запроса scopes дополнительно ограничиваются scopes текущей роли из БД; role-specific проверки сервисов сохраняют иерархию управления участниками.

| Scope | Доступ |
|---|---|
| `account:read` | Текущий account и его настройки |
| `members:read`, `members:write` | Просмотр и управление участниками с дополнительной проверкой допустимой роли |
| `projects:read`, `projects:write` | Просмотр и управление проектами |
| `agents:read`, `agents:write` | Чтение агента и изменение draft/release |
| `dialogs:read`, `dialogs:write` | Чтение доступных диалогов, история и операторские сообщения |
| `billing:read`, `billing:write` | Billing endpoints; запись доступна owner/admin |

| Роль | Scopes |
|---|---|
| `owner` | Все перечисленные scopes |
| `admin` | Все перечисленные scopes; управление membership ограничено созданием/изменением/удалением `operator` |
| `operator` | `dialogs:read`, `dialogs:write`; в доступных диалогах доступны все действия по ведению диалога, кроме настройки диалога и LLM; доступ проверяется по назначению |

### Матрица endpoint permissions — текущая реализация

Пути в таблице указаны относительно `/api/v1`. Это снимок проверок уже реализованных API и сервисов, а не список новых endpoints для фронтенда и не утверждение, что продуктовая модель доступа окончательна. Фронтенд test-chat использует пользовательские маршруты из §8. Маршруты MAX webhook, internal onboarding, server-credential authorization и platform-admin предназначены для интеграций/внутреннего управления, не для пользовательского UI.

| Endpoint | Scope / аутентификация | Роли и дополнительные проверки |
|---|---|---|
| `GET /account` | `account:read` | `owner`, `admin`; account берётся из principal |
| `GET /account/members` | `members:read` | `owner`, `admin`; сервис проверяет доступ к membership |
| `POST`, `PATCH`, `DELETE /account/members...` | `members:write` | `owner`, `admin`; сервис дополнительно проверяет допустимость управления ролью |
| `GET /projects`, `GET /projects/{project_id}` | `projects:read` | `owner`, `admin`; ресурсы ограничены account из principal |
| `POST /projects`, `PATCH /projects/{project_id}`, `POST /projects/{project_id}/archive`, `DELETE /projects/{project_id}`, `POST /projects/{project_id}/restore` | `projects:write` | `owner`, `admin`; операции проверяют принадлежность project account |
| `GET /projects/{project_id}/agent`, `GET /projects/{project_id}/agent/editor-schema`, `GET /templates...`, `GET /projects/{project_id}/scenario-templates...` | `agents:read` | `owner`, `admin`; project-scoped handlers передают principal в persistence-сервисы |
| `POST /projects/{project_id}/agent`, `PATCH /projects/{project_id}/agent/draft`, `POST /projects/{project_id}/agent/draft/validate`, `/publish`, `/rollback`, `/agent/draft/template-installations`, а также мутации `/projects/{project_id}/scenario-templates...` | `agents:write` | `owner`, `admin`; validate дополнительно проверяет entitlement `configuration` |
| `GET /projects/{project_id}/agent/test-sessions...` | `agents:read` | `owner`, `admin`; сессия ограничена создавшим её пользователем; чтение текущего агента делегируется persistence-сервису |
| `POST /projects/{project_id}/agent/test-sessions...`, `PATCH /projects/{project_id}/agent/test-sessions/.../messages/{message_id}` | `agents:write` | `owner`, `admin`; явно требуется project `MANAGE`, для сессии проверяется создавший её пользователь |
| `GET /operations/{operation_id}` | Для каталога: owner/admin `projects:read`, назначенный operator `dialogs:read`; для прочих операций `dialogs:read` | Каталог: операции доступного проекта, платный поиск оператора — только собственный. Остальные: owner/admin — доступные проекты, operator — назначенные доставки либо собственная доставка завершения эскалации |
| `GET /projects/{project_id}/dialogs`, `GET /dialogs/{dialog_id}`, `GET /dialogs/{dialog_id}/messages` | `dialogs:read` | `owner`, `admin`; `operator` — только для доступных/назначенных диалогов |
| `GET /projects/{project_id}/escalations` | `dialogs:read` | `owner`, `admin`; для `operator` требуется активный доступ к project |
| `POST /dialogs/{dialog_id}/messages`, `/notes`, `/escalation/accept` | `dialogs:write` | `owner`, `admin`; `operator` — только для назначенного ему диалога |
| `POST /projects/{project_id}/dialogs` | `dialogs:write` | `owner`, `admin`; требуется project `MANAGE` |
| `POST /dialogs/{dialog_id}/escalations/{escalation_id}/claim` | `dialogs:write` | Требуется активное членство `operator` в project |
| `GET /projects/{project_id}/channels` | `projects:read` | `owner`, `admin`; возвращаются только безопасные metadata каналов |
| `GET`, `PUT /projects/{project_id}/secrets` | `projects:write` | `owner`, `admin`; секреты создаются/обновляются в account-scoped vault, GET возвращает только metadata |
| `POST /projects/{project_id}/channels/connect` | `projects:write` | `owner`, `admin`; требуется project `MANAGE`; generic endpoint, сейчас поддерживается только `provider=max` |
| `POST /projects/{project_id}/channels/max/connect` | `projects:write` | `owner`, `admin`; legacy MAX endpoint, оставлен для совместимости |
| `GET /billing/plans`, `/subscription`, `/dancoin`, `/invoices`, `/usage` | `billing:read` | `owner`, `admin`; account определяется principal |
| `GET /llm/models` | `billing:read` | `owner`, `admin`; active account membership is required |
| `POST /billing/subscription/change`, `/checkout`, `/dancoin/purchase`, `/refund-requests` | `billing:write` | `owner`, `admin`; write дополнительно проверяется `require_billing_admin` |
| `POST /realtime/tickets` | `dialogs:read` | `owner`, `admin`, `operator`; WebSocket далее авторизуется одноразовым ticket, доступ `operator` ограничен его назначенными диалогами |
| `POST /platform/templates...` | `platform:templates:write` | Platform admin credential; это не account-role. Создаёт шаблоны сценариев, скиллов и агентов |
| `GET /llm/provider-models` | `PLATFORM_ADMIN_API_KEY` | Platform admin credential; просмотр моделей внешнего LLM-провайдера |
| `POST /llm/models/sync` | `PLATFORM_ADMIN_API_KEY` | Platform admin credential; синхронизация каталога моделей |
| `GET /llm/admin/models` | `PLATFORM_ADMIN_API_KEY` | Platform admin credential; просмотр всех версий моделей и их тарифного статуса |
| `PUT /llm/admin/models/pricing` | `PLATFORM_ADMIN_API_KEY` | Platform admin credential; изменение ставок Dancoin и версии цены |
| `PATCH /llm/admin/models/capabilities` | `PLATFORM_ADMIN_API_KEY` | Platform admin credential; изменение проверяемых возможностей модели |
| `POST /webhooks/max/{project_id}/{channel_id}` | JWT/scope не требуются | Проверяется `X-Max-Bot-Api-Secret` относительно секрета канала |
| `POST /auth/authorization`, `POST /internal/onboarding/accounts` | JWT/scope не требуются | Server credential; правила заданы для соответствующих S2S маршрутов |
| `POST /auth/refresh`, `POST /auth/switch-account` | JWT/scope не требуются | Используется refresh cookie и проверяется активное членство |
| `WS /ws` | JWT/scope не требуются при подключении | Используется одноразовый ticket; membership и права realtime проверяются сервером |

Список фиксирует фактические guards; при утверждении контракта нужно отдельно подтвердить, что эта матрица является целевой политикой, а не только текущей реализацией.

Фоновые jobs, worker, выбор зафиксированной draft revision, runtime, Outbox и отправка в MAX остаются внутренними процессами backend. UI отправляет пользовательскую команду и получает `operation_id`; `GET /operations/{operation_id}` и WebSocket сообщают только безопасный статус, а не раскрывают job payload или выполнение внутренних шагов.

## 4. Ошибки

Предлагаемый единый формат ошибок:

```json
{
  "error": {
    "code": "validation_error",
    "message": "Request validation failed",
    "request_id": "uuid",
    "details": [
      {
        "field": "name",
        "reason": "required"
      }
    ]
  }
}
```

`details` может отсутствовать. Текст ошибки и детали не должны раскрывать секреты, PII, внутренние SQL-ошибки или наличие чужого tenant-ресурса.

Предлагаемое отображение HTTP-статусов:

| HTTP | Случай |
|---|---|
| `400` | Некорректный формат запроса, который не покрывается schema validation |
| `401` | Нет или невалидна аутентификация |
| `403` | Недостаточно scope/роли |
| `404` | Ресурс не найден или недоступен этому tenant |
| `409` | Конфликт состояния или повтор Idempotency-Key с другим телом |
| `413` | Превышен размер тела/файла |
| `415` | Неподдерживаемый Content-Type |
| `422` | Ошибка валидации DTO |
| `429` | Rate limit |
| `500` | Неожиданная внутренняя ошибка |
| `402` | Нет активной подписки/баланса, если этого требует Entitlements Engine |

Точные доменные коды ошибок и HTTP-маппинг должны быть согласованы с существующими доменными исключениями и Entitlements Engine.

## 5. Идемпотентность и фоновые операции

### Idempotency-Key

Для повторяемых изменяющих операций используется заголовок `Idempotency-Key` длиной 1–200 символов. Он обязателен для:

- первичного provisioning;
- создания ресурса или заявки;
- создания/запуска диалога;
- приёма frontend-сообщения;
- операторского сообщения/заметки, если запрос может безопасно повториться после timeout.

Дополнительно ключ обязателен для изменяющих account membership, project и agent draft/release API. Для webhook dedupe выполняется по provider event ID и channel/project; повторное событие не создаёт второе входящее сообщение или job. Повтор с тем же ключом и тем же телом возвращает исходный результат; тот же ключ с другим телом — `409`.

Ключ также обязателен для публикации версии проектного шаблона (`POST /api/v1/projects/{project_id}/scenario-templates/{template_id}/publish`): повтор с тем же ключом и телом возвращает исходный результат, а повтор ключа с другим телом — `409`.

Результат и отпечатки ключа/тела хранятся 30 дней; после истечения срока ключ может быть использован для новой операции. Если официальный provider event ID длиннее 200 символов, потребуется расширить соответствующую колонку до подключения provider.

### Статус операции

Endpoint статуса фоновой операции:

```http
GET /api/v1/operations/{operation_id}
```

Endpoint требует Bearer JWT и доступ к проекту операции. Для upload/import/indexing/search каталога применяется catalog read policy: owner/admin — projects:read; operator — dialogs:read и активное назначение в проекте (платные поиски только собственные). Прочие операции требуют dialogs:read и прежних project/dialog access checks. Ответ:

```json
{
  "operation_id": "uuid",
  "status": "queued",
  "created_at": "2026-12-04T12:00:00Z",
  "updated_at": "2026-12-04T12:00:00Z",
  "error": null
}
```

Публичные статусы маппятся из `background_jobs`: `pending`/`retrying` → `queued`, `processing` → `processing`, `completed` → `succeeded`, `dead_letter` → `failed`. Для `failed` возвращается безопасная ошибка `{ "code": "operation_failed", "message": "The operation failed." }`; внутренние job payload, `last_error` и stack traces не раскрываются. Неизвестный operation ID возвращает `404 operation_not_found`; неизвестный внутренний статус — `500 operation_status_unavailable`.

## 6. Диалоги, сообщения и входящие события

### Правило владения сессией

В соответствии с текущим правилом ТЗ API не создаёт и не изменяет `chat_sessions`/`chat_messages` напрямую. API/webhook валидирует и нормализует событие, записывает Inbox и durable job; Dialog Worker создаёт/находит сессию и обрабатывает событие. Историю API читает из БД синхронно.

Это правило необходимо сверить с формулировкой Части 4 «создать/найти сессию». Предложение: создание/возобновление сессии доступно как команда, переданная worker-у, а не как прямое изменение сессии из HTTP handler.

### Webhook провайдера

Подключение MAX:

```http
POST /api/v1/projects/{project_id}/channels/max/connect
Content-Type: application/json

{"bot_access_token": "<MAX bot access token>"}
```

Подключение выполняется через generic channel connect endpoint; в текущей реализации поддерживается только MAX. Backend проверяет токен через MAX `GET /me`, создаёт канал `max:{bot_id}` в tenant проекта, сохраняет credentials зашифрованными и регистрирует MAX-подписку. Legacy endpoint `POST /api/v1/projects/{project_id}/channels/max/connect` сохранён и также подключает MAX. `PUBLIC_API_BASE_URL` должен быть публично доступен MAX по HTTPS/443.

`GET /api/v1/projects/{project_id}/secrets` возвращает только `id`, `provider`, `name`, `created_at` и `updated_at`; значения секретов никогда не возвращаются. `PUT /api/v1/projects/{project_id}/secrets` принимает `provider`, `name` и `values` (JSON map секретных значений), шифрует их и выполняет account-scoped upsert. MAX credentials могут включать `bot_access_token`; generic `POST /api/v1/projects/{project_id}/channels/connect` принимает `provider=max` и ссылку `credential_secret_id` (либо legacy-style token). Неизвестный/пока не реализованный provider отклоняется с `422 unsupported_provider`.

При сетевой ошибке или отказе MAX канал может остаться созданным без успешной регистрации подписки. Повторное подключение использует сохранённые credentials. MAX `POST /subscriptions` настраивает или обновляет подписку бота; повтор с тем же URL и secret безопасно восстанавливает регистрацию после потерянного ответа.

Входящий маршрут:

```http
POST /api/v1/webhooks/max/{project_id}/{channel_id}
```

Пара `project_id`/`channel_id` однозначно задаёт tenant-scoped канал. Backend проверяет `X-Max-Bot-Api-Secret`, нормализует MAX Update и сохраняет сообщение/callback в Inbox и очередь до подтверждения webhook-запроса. Повтор события дедуплицируется; неподдерживаемые типы сохраняются в Inbox без job.

Последовательность:

1. Проверить `X-Max-Bot-Api-Secret` и принадлежность канала проекту.
2. Проверить обязательные поля MAX Update и ограничения размера.
3. В одной транзакции зафиксировать Inbox event и durable processing job.
4. Только после commit вернуть HTTP `200 OK`, как требует MAX.
5. Не запускать LLM и не ждать worker внутри HTTP-запроса.

Идемпотентность provider events: `provider_event_id` строится как SHA-256 от канонического JSON payload; уникальность в БД — `(project_id, channel_id, provider_event_id)`.

Ответ:

```json
{
  "ok": true,
  "event_id": "uuid",
  "duplicate": false,
  "ignored": false
}
```

Для повторной доставки того же Update ответ содержит `duplicate: true` и ID уже сохранённого Inbox-события.

### Dialog endpoints

| Method | Path | Назначение | Режим |
|---|---|---|---|
| `GET` | `/api/v1/projects/{project_id}/dialogs` | Список доступных диалогов; фильтры по статусу/назначению | Синхронно |
| `GET` | `/api/v1/projects/{project_id}/escalations` | Ограниченные карточки активных и пропущенных эскалаций проекта | Синхронно |
| `GET` | `/api/v1/dialogs/{dialog_id}` | Метаданные доступного диалога | Синхронно |
| `GET` | `/api/v1/dialogs/{dialog_id}/messages` | История сообщений с пагинацией; автоматически продвигает курсор прочтения и возвращает `last_read_message_id` | Синхронно |
| `POST` | `/api/v1/projects/{project_id}/dialogs` | Принять сообщение через authenticated API; InboxEvent и job создаются в одной транзакции | `202` |
| `POST` | `/api/v1/dialogs/{dialog_id}/messages` | Поставить операторское сообщение в worker/Outbox | `202` |
| `POST` | `/api/v1/dialogs/{dialog_id}/notes` | Поставить внутреннюю системную заметку в worker | `202` |
| `POST` | `/api/v1/dialogs/{dialog_id}/escalation/accept` | Принять адресованное оператору предложение эскалации | `202` |
| `POST` | `/api/v1/dialogs/{dialog_id}/escalations/{escalation_id}/claim` | Забрать пропущенную эскалацию без назначенного оператора | `200` |
| `POST` | `/api/v1/dialogs/{dialog_id}/escalation/resolve` | Атомарно завершить эскалацию и поставить финальное сообщение в Outbox; доступно назначенному оператору или owner/admin проекта; возвращает `operation_id` | `202` |

`POST /projects/{project_id}/dialogs` требует `dialogs:write` и project-manager права. Тело содержит `channel_id`, `customer_id`, `external_chat_id`, `text` и необязательный `external_message_id`. `Idempotency-Key` обязателен и используется как `provider_event_id`; HTTP idempotency и уникальность Inbox предотвращают повторное создание задания. Ответ `202` содержит `status`, `event_id` и признак `duplicate`. HTTP handler не создаёт `DialogSession`; его создаёт worker при обработке InboxEvent.

`GET /projects/{project_id}/escalations` возвращает `{"items": [...], "next_cursor": ...}`; карточка содержит `id`, `dialog_id`, `project_id`, `reason`, `summary`, `assignee_membership_id`, `status`, `sla_deadline`, `offer_count`, `offer_expires_at`, `missed_at`, `created_at` и `updated_at`. Очередь включает `open`, `searching` и `missed` эскалации; cursor основан на `created_at` и `id`.

Операторское сообщение, системная заметка и команды эскалации требуют `dialogs:write`; чтение очереди требует `dialogs:read`. Owner/admin видят данные своего account; активный operator проекта видит в общей очереди ограниченные карточки эскалаций проекта. Полная история и отправка сообщений доступны только после назначения оператора на диалог. Предложение принимается через durable job (`202`); missed-эскалация без другого активного handoff может быть захвачена активным оператором проекта через идемпотентную DB-операцию (`200`), которая создаёт `DialogOperatorAssignment`, сохраняет статус `missed` и возвращает `{"status": "claimed", "escalation_id": "<id>", "dialog_id": "<id>"}`. После claim используются существующие endpoints чтения диалога/истории и отправки операторского сообщения. Остальные асинхронные команды требуют `Idempotency-Key`, фиксируются как durable job и возвращают `202` с `job_id`; accept возвращает `{"status": "accepted", "job_id": "<job-id>"}`. Worker сохраняет `operator` message и создаёт Outbox delivery; `system` note сохраняется внутри истории, не доставляется клиенту и имеет `delivery_status=not_required`. `POST /dialogs/{dialog_id}/escalation/resolve` доступен назначенному оператору или owner/admin проекта: в одной транзакции переводит эскалацию в `resolved`, удаляет назначение, снимает `automation_paused`, сохраняет финальное сообщение `Спасибо за обращение!` и Outbox delivery. Ответ `202` содержит `operation_id`; оператор может опрашивать статус этой доставки даже после снятия назначения, но другие операторы получают маскирующий `404`. После успешной доставки операторского ответа покупателю запускается отдельный 5-минутный таймер. Если за это время покупатель не ответил и оператор не отправил новое сообщение, эскалация автоматически завершается, пауза снимается, а в Outbox ставится системное `Спасибо за обращение!`. Ответ покупателя до срока оставляет эскалацию открытой; таймер запускается заново после следующего доставленного ответа оператора. Это не SLA поиска оператора: `operator_search_window_minutes` ограничивает поиск/назначение оператора. Если при обработке offer job свободного оператора нет, inbound automation возобновляется, хотя эскалация остаётся открытой и поиск продолжает работу. `automation_paused` блокирует только inbound automation и не задерживает Outbox. Публичных `bot/resume` и `PATCH agent/status` нет.

Роли `user`, `assistant`, `operator`, `system` и статус `not_required` добавлены миграцией `20261207_dialog_message_roles`. Outbox ссылается на соответствующее исходящее сообщение через `chat_message_id`, что позволяет обновлять его delivery status после доставки.

### Назначение и нагрузка оператора

Одновременно оператор может иметь назначенными не более двух активных диалогов по умолчанию; Owner/Admin могут менять лимит на уровне account. В лимит входят только назначенные оператору диалоги, взятые в работу, а диалоги общей очереди слот не занимают. При достижении лимита backend отклоняет новое принятие/назначение с `409 operator_capacity_reached`.

Оператор может отклонить эскалацию при высокой нагрузке. Отклонённый диалог остаётся открытым, возвращается в общую очередь и не теряет историю; фиксируются оператор, время и указанная причина отказа. Отклонение не считается закрытием диалога.

Для назначенного диалога `unread_count` считается отдельно для оператора по автоматически сохраняемому курсору прочтения. При успешном запросе страницы истории backend продвигает курсор до самого нового сообщения в выданной странице и возвращает `last_read_message_id`; запрос более старой страницы курсор назад не перемещает. Подключение к WebSocket само по себе позицию прочтения не меняет. В общей очереди отображается общий `pending_inbound_count`, без персонального read cursor.

### Пагинация

Списки диалогов и история сообщений используют opaque cursor с размером страницы по умолчанию 50 и максимум 100. Для диалогов стабильный порядок — `(last_activity_at, id)` по убыванию; для сообщений — `(created_at, id)` по убыванию, при этом элементы страницы возвращаются хронологически. `next_cursor` запрашивает более старую страницу. Ответ:

```json
{
  "items": [],
  "next_cursor": null
}
```

Provider webhooks без JWT, проверка подписей MAX/Telegram и provider-specific декодеры в текущем API не входят; они остаются отдельной задачей backlog. В development/local/test worker использует fake runtime и fake delivery adapter; production/staging адаптеры подключаются отдельной задачей.

## 7. WebSocket

Подключение выполняется после получения одноразового ticket:

```http
WS /api/v1/ws?ticket=<ticket>
```

Соединение tenant-scoped. Подписка на dialog IDs проверяется backend-ом; клиент не может подписаться на чужой диалог.

Предлагаемые события:

- `message.created`;
- `message.delivery_updated`;
- `operation.updated`;
- `dialog.pool_updated` — изменение строки диалога в пуле оператора.

Пример server event:

```json
{
  "type": "message.created",
  "event_id": "uuid",
  "occurred_at": "2026-01-01T12:00:00Z",
  "data": {
    "dialog_id": "uuid",
    "message_id": "uuid"
  }
}
```

Событие `dialog.pool_updated` содержит `dialog_id`, `last_message_preview`, `last_message_at`, `last_activity_at`, а также `unread_count` для назначенного диалога либо `pending_inbound_count` для общей очереди. Оно отправляется только подключённым операторам, имеющим право видеть соответствующий диалог; неназначенным операторам передаётся только ограниченная карточка из общей очереди. Клиент обновляет строку пула и сортирует её по `(last_activity_at, dialog_id)` по убыванию, как в REST-списке диалогов.

Курсор прочтения сохраняется автоматически при успешном получении истории через `GET /api/v1/dialogs/{dialog_id}/messages`; отдельная команда подтверждения курсора не требуется. В ответе возвращается `last_read_message_id` для восстановления позиции.

Для браузерного WebSocket используется одноразовый connection ticket, получаемый по обычному JWT через `POST /api/v1/realtime/tickets` (`201 Created`, ответ `{ "ticket": "...", "expires_at": "..." }`). Долгоживущий JWT не передаётся в query string. Ticket действует 60 секунд и расходуется при успешном подключении. Heartbeat — каждые 30 секунд; клиент отвечает `heartbeat_ack` с тем же `event_id`. При reconnect клиент запрашивает новый ticket и сверяет состояние через REST API; WebSocket не предоставляет клиентский cursor для восстановления пропущенных test-chat событий. Live-fanout использует poller по `DomainEvent` и delivery status в общей БД с интервалом 1 секунда на процесс.

Test-chat публикует отдельные события в общем envelope `{ "type": "<event>", "event_id": "uuid", "occurred_at": "timestamp", "data": {...} }`:

- `test.session.updated`: `data` содержит `test_session_id`, `current_run_id`, `status` (`active`/`paused`), `is_paused`, `last_activity_at`.
- `test.message.created`: `data` содержит `test_session_id` и `message` — DTO сообщения из §8, включая `draft_revision`, `handoff_preview` и `failure_code`.
- `test.operation.updated`: `data` содержит `test_session_id`, `operation_id`, публичный `status` (`queued`/`processing`/`succeeded`/`failed`) и `error` (`{ "code", "message" }` при `failed`, иначе `null`).

Test-chat события получают активные membership аккаунта с ролью `owner` или `admin`; возможность открыть WebSocket сама по себе не даёт оператору доступ к этим событиям. События служат уведомлениями об изменениях, а REST API — источником актуального состояния. Клиенту следует дедуплицировать события по `event_id` и перечитывать состояние после reconnect.

## 8. API управления

Маршруты ниже — целевой inventory API Части 4. Этот документ фиксирует требования и открытые решения независимо от текущего статуса реализации; фактическое состояние реализации ведётся в `DATA_MODEL_DESIGN.md`. DTO конкретных бизнес-ресурсов описываются отдельно на основе их application services и моделей; отсутствие сервиса не должно компенсироваться бизнес-логикой внутри router.

### Account и membership

| Method | Path | Назначение |
|---|---|---|---|---|
| `GET` | `/api/v1/account` | Текущий account по principal |
| `GET` | `/api/v1/account/members` | Список участников |
| `POST` | `/api/v1/account/members` | Добавление участника |
| `PATCH` | `/api/v1/account/members/{user_id}` | Изменение роли/статуса |
| `DELETE` | `/api/v1/account/members/{user_id}` | Удаление/отключение membership |

Здесь `member` означает участника команды **аккаунта** (tenant), а не участника клиентского диалога. Это запись `account_memberships`, привязанная к canonical backend user из `users`; внешний Bitrix ID хранится отдельно в `user_identities` и разрешается через identity mapping. Роли: `owner`, `admin`, `operator`; состояние membership: `active` или `disabled`.

`GET` списка доступен `owner`/`admin` со scope `members:read`; изменения используют `members:write`, а решения о роли и tenant применяют membership services. `POST` принимает canonical backend `user_id` и роль `admin` или `operator`; `PATCH` принимает ровно одно поле `role` или `status`; `DELETE` удаляет membership. `account_id` всегда берётся из principal, не из запроса.

Добавление account member не назначает его автоматически на проекты или диалоги. Доступ оператора к диалогам регулируется отдельно назначениями проекта/диалога.

Правила ролей реализуются существующими membership services. Владелец и администратор не взаимозаменяемы; запрет на удаление/понижение последнего owner сохраняется.

### Project invitations и участники проекта (запланированный контракт, не реализовано)

Пользователь проходит обычную регистрацию и onboarding, получает собственный аккаунт с ролью `owner`, а затем может принять приглашение в чужой проект. Приглашение создаёт отдельное project membership напрямую между `project_id` и canonical `user_id`; оно не создаёт и не изменяет `account_memberships` владельца проекта. `account_id` в JWT остаётся личным аккаунтом пользователя; доступ к проекту проверяется по project membership.

| Method | Path | Назначение |
|---|---|---|
| `POST` | `/api/v1/projects/{project_id}/invitations` | Создать приглашение с ролью `admin` или `operator`; вернуть invitation token для формирования ссылки |
| `POST` | `/api/v1/project-invitations/accept` | Принять приглашение после обычной аутентификации и onboarding |
| `DELETE` | `/api/v1/projects/{project_id}/invitations/{invitation_id}` | Отозвать не принятое приглашение |
| `GET` | `/api/v1/projects/{project_id}/members` | Получить участников проекта |
| `PATCH` | `/api/v1/projects/{project_id}/members/{membership_id}` | Изменить project role или статус |
| `DELETE` | `/api/v1/projects/{project_id}/members/{membership_id}` | Удалить участника из проекта |

Создание приглашения принимает `{ "role": "admin" | "operator" }`. Принятие принимает `{ "token": "<opaque invitation token>" }` и использует user identity текущего principal; API не создаёт вторую backend identity при повторной регистрации того же Bitrix user. Сырой token возвращается только при создании приглашения; хранится его hash. Приглашение принимается один раз. Точный срок действия приглашения определяется при реализации и должен возвращаться в ответе создания.

Владелец проекта — owner аккаунта, к которому принадлежит проект; он может приглашать, менять и удалять `admin`/`operator`. Project `admin` может приглашать, менять и удалять только `operator`; project `operator` не управляет участниками. Project role даёт доступ только к указанному проекту и не предоставляет account-wide прав. Текущие роли `admin`/`operator` в `account_memberships` не используются как замена проектному членству.

Все изменяющие операции используют `Idempotency-Key`. Доступ к проектному маршруту проверяется по связи проекта с аккаунтом и активному project membership либо владению аккаунтом проекта; `account_id` в токене приглашённого может отличаться от `project.account_id`. Права по отдельным разделам и отдельным агентам отложены на будущее и не входят в этот контракт.

### Projects

| Method | Path | Назначение |
|---|---|---|
| `GET` | `/api/v1/projects` | Список собственных проектов и проектов, где пользователь — активный участник |
| `POST` | `/api/v1/projects` | Создание проекта |
| `GET` | `/api/v1/projects/{project_id}` | Получение проекта |
| `PATCH` | `/api/v1/projects/{project_id}` | Обновление проекта |
| `POST` | `/api/v1/projects/{project_id}/archive` | Архивация |
| `DELETE` | `/api/v1/projects/{project_id}` | Запрос удаления/retention flow |
| `POST` | `/api/v1/projects/{project_id}/restore` | Восстановление в установленный период |

Создание принимает только `locale` и `timezone`; сервер создаёт проект со `settings={}` и `status="active"`. Создание проверяет активную подписку, `project_create` entitlement и квоту `max_projects`; отсутствие разрешающей подписки возвращает `402`, превышение квоты — `403`. PATCH меняет только `locale`/`timezone` и проверяет `configuration` entitlement: активная подписка или configuration grace period. Чтение требует `projects:read`, изменения — `projects:write`; сервис проверяет владение аккаунтом проекта либо активное project membership с подходящей ролью. `account_id` в JWT остаётся личным контекстом и не подменяется аккаунтом приглашённого проекта.

`POST .../archive` и `DELETE /api/v1/projects/{project_id}` создают retention-запрос и отвечают `202` со статусом проекта `archived` и статусом удаления `pending`. Восстановление отвечает проектом при допустимом состоянии retention-запроса; конфликт состояния отображается как `409`.

### Agent, channels, catalog, knowledge base, leads, analytics

Реализуемый API agent draft/release:

`GET /agent` возвращает `draft_config` и отдельный `draft_layout`. `PATCH /agent/draft` принимает обязательный объект `config` и необязательный объект `layout`; пропущенный `layout` или `null` сохраняет прежнее значение, `{}` очищает его, а непустой объект заменяет целиком. Канонический layout v2 содержит `scenarios`, где ключ — `scenario.id`, а значение содержит собственные `nodes` (словарь по `node.id`) и `viewport`; поэтому одинаковые node IDs в разных сценариях не конфликтуют. Legacy layout v1 использовал один плоский `nodes` и общий `viewport`; редактор мигрирует его локально: копирует позицию старого node ID в каждое совпадение по сценариям и переносит общий viewport в каждый mini-graph. Layout не входит в `config`, опубликованный release или вход runtime; отдельные endpoint’ы для нод не используются.

`GET /agent/editor-schema` возвращает backend-owned схему визуального конструктора и требует `agents:read`. Ответ содержит текущую `schema_version`, metadata формы `scenario` (включая display `name`), JSON Schema каждого node type, required/enum/constraints, UI controls, правила inputs/outputs и `edges[].branch`, текущую и legacy-схемы `draft_layout`, а также полный JSON Schema `scenario_graph`. `Scenario.name` — необязательное поле для обратной совместимости старых графов; новые сценарии редактор создаёт с непустым `name`, и интерфейс отображает `name` с fallback на `id` для старых записей. `tool_catalog` строится из зарегистрированных backend tool definitions и содержит ID, описание, JSON Schema аргументов, timeout и лимит result; реальные business tools появляются здесь только после backend registration. React Flow не дублирует поля узлов в frontend-коде: палитра, формы и output handles строятся из этого ответа. Runtime executor, секреты провайдера и billing-данные в editor schema не входят.

| Method | Path | Назначение |
|---|---|
| `GET` | `/api/v1/projects/{project_id}/agent` | Текущий агент, draft config и отдельный `draft_layout` |
| `GET` | `/api/v1/projects/{project_id}/agent/releases/{release_id}` | Неизменяемый snapshot опубликованного релиза |
| `POST` | `/api/v1/projects/{project_id}/agent` | Создание одного агента проекта |
| `PATCH` | `/api/v1/projects/{project_id}/agent/draft` | Сохранение draft config и отдельного layout визуального редактора |
| `POST` | `/api/v1/projects/{project_id}/agent/draft/validate` | Валидация draft и scenario graph без публикации |
| `POST` | `/api/v1/projects/{project_id}/agent/publish` | Публикация неизменяемого release snapshot |
| `POST` | `/api/v1/projects/{project_id}/agent/rollback` | Переключение active release |
| `GET` | `/api/v1/operations/{operation_id}` | Состояние фоновой операции: `queued`, `processing`, `succeeded` или `failed`; operator может читать только разрешённую delivery-операцию диалога |
| `GET` | `/api/v1/templates?type={agent|scenario|skill}` | Список опубликованных шаблонов сценариев, скиллов и агентов; фильтр `type` необязателен |
| `GET` | `/api/v1/templates/{template_id}` | Метаданные и опубликованные версии шаблона сценария, скилла или агента |
| `POST` | `/api/v1/projects/{project_id}/agent/draft/template-installations` | Установка опубликованной версии шаблона типа `agent`, `scenario` или `skill` |
| `GET`, `POST` | `/api/v1/projects/{project_id}/scenario-templates` | Список и создание приватных шаблонов проекта |
| `GET`, `PATCH` | `/api/v1/projects/{project_id}/scenario-templates/{template_id}` | Чтение и изменение draft приватного шаблона проекта |
| `POST` | `/api/v1/projects/{project_id}/scenario-templates/{template_id}/versions` | Создание новой неизменяемой версии приватного шаблона |
| `POST` | `/api/v1/projects/{project_id}/scenario-templates/{template_id}/publish` | Публикация выбранной в теле запроса версии проектного шаблона; требует `agents:write`, доступа к проекту и `Idempotency-Key`; возвращает `ScenarioTemplateVersionRead` |
| `POST` | `/api/v1/platform/templates` | Создание шаблона сценария, скилла или агента для общего каталога администратором платформы |
| `POST` | `/api/v1/platform/templates/{template_id}/versions` | Создание версии шаблона сценария, скилла или агента администратором платформы |
| `POST` | `/api/v1/platform/templates/{template_id}/publish` | Публикация шаблона сценария, скилла или агента для общего каталога |

`GET /templates` возвращает только опубликованные платформой шаблоны сценариев, скиллов и агентов. `CatalogTemplateRead` содержит `id`, `template_type` (`agent` | `scenario` | `skill`), `name`, `description` и опубликованные версии; `CatalogTemplateVersionRead` содержит `template_id`, `version`, `status`, `published_at` и типизированный `payload`. Для создания и версионирования platform admin передаёт `template_type`, метаданные и payload; сервер валидирует payload по типу до публикации. Payload `agent` — полный исполняемый `AgentConfig`, `scenario` — один сценарий или bundle, `skill` — объект `{id, name, description, instructions}`. Секреты, credentials и данные конкретного проекта в payload запрещены. Новые устанавливаемые версии шаблонов сценариев содержат `scenario_graph` v2; опубликованные версии v1 не переписываются.
| `POST` | `/api/v1/projects/{project_id}/agent/test-sessions` | Создать изолированный preview текущего draft |
| `GET` | `/api/v1/projects/{project_id}/agent/test-sessions/current` | Получить текущий тестовый чат после открытия/перезагрузки панели |
| `GET` | `/api/v1/projects/{project_id}/agent/test-sessions/{test_session_id}` | Состояние текущего тестового чата |
| `GET` | `/api/v1/projects/{project_id}/agent/test-sessions/{test_session_id}/messages` | Сообщения текущего тестового чата |
| `POST` | `/api/v1/projects/{project_id}/agent/test-sessions/{test_session_id}/messages` | Отправить синтетическое сообщение и запустить preview |
| `PATCH` | `/api/v1/projects/{project_id}/agent/test-sessions/{test_session_id}/messages/{message_id}` | Отредактировать последнее сообщение пользователя с сохранением предыдущего контекста |
| `POST` | `/api/v1/projects/{project_id}/agent/test-sessions/{test_session_id}/restart` | «Новый чат»: очистить текущую переписку и контекст |
| `POST` | `/api/v1/projects/{project_id}/agent/test-sessions/{test_session_id}/pause` | Приостановить тестовый прогон |
| `POST` | `/api/v1/projects/{project_id}/agent/test-sessions/{test_session_id}/resume` | Возобновить тестовый прогон |

### Доступ и общие правила

Все пути ниже имеют префикс `/api/v1`. Запросы передают `Authorization: Bearer <JWT>`. Чтение test-chat и операций требует `agents:read` и проектного доступа `READ`; создание, отправка, редактирование, restart, pause и resume требуют `agents:write` и проектного доступа `MANAGE`. По текущей access policy эти права доступны `owner`/`admin`.

Все изменяющие запросы требуют `Idempotency-Key` длиной 1–200 символов. Запрос создания чата и все контрольные операции выполняются без тела. Send/edit принимают только JSON `{ "content": "..." }`; длина — 1–10000 символов, дополнительные поля запрещены. На текущем этапе создаётся один текущий чат для пользователя, проекта и выбранного сервером текущего агента; `agent_id` клиент не передаёт.

### Получение или создание текущего чата

- `GET /projects/{project_id}/agent/test-sessions/current` возвращает `200 OK` и DTO чата. Если чат отсутствует или удалён по retention, возвращает `404 test_session_not_found`.
- `POST /projects/{project_id}/agent/test-sessions` создаёт чат и возвращает `201 Created` с тем же DTO. Если чат уже существует, возвращает `409 test_session_exists`; после этого клиент запрашивает текущий чат через GET.
- `GET /projects/{project_id}/agent/test-sessions/{test_session_id}` возвращает `200 OK` с DTO чата либо `404 test_session_not_found`.

Ответ этих трёх endpoints:

```json
{
  "test_session_id": "8d46e314-2c39-4fe1-9b76-05c3bd9be0d1",
  "current_run_id": "a72e9b64-0ef6-48f0-ac5c-1b3d82edb7db",
  "status": "active",
  "is_paused": false,
  "last_activity_at": "2026-12-21T12:00:00Z"
}
```

### Чтение истории

`GET /projects/{project_id}/agent/test-sessions/{test_session_id}/messages` возвращает `200 OK`:

```json
{
  "items": [
    {
      "message_id": "a1c26229-75b2-4c12-9511-677584d4dcc1",
      "run_id": "a72e9b64-0ef6-48f0-ac5c-1b3d82edb7db",
      "role": "assistant",
      "content": "Здравствуйте! Чем могу помочь?",
      "created_at": "2026-12-21T12:00:02Z",
      "status": "succeeded",
      "draft_revision": 8,
      "handoff_preview": null,
      "failure_code": null,
      "input_tokens": 48,
      "output_tokens": 16,
      "dancoin_cost": "0.02"
    }
  ],
  "next_cursor": null
}
```

Поля сообщения: `message_id`, `run_id`, `role` (`user`/`assistant`), `content`, `created_at`, `status` (`pending`/`processing`/`succeeded`/`failed`), `draft_revision`, `handoff_preview`, `failure_code`, `input_tokens`, `output_tokens` и `dancoin_cost`. Токены и стоимость агрегируют фактический usage всех биллинговых LLM-вызовов ответа, включая tool rounds; если вызовов не было или фактический usage недоступен, значения равны `null` (не фиктивный ноль). `dancoin_cost` — фактически рассчитанная стоимость в Dancoin. `draft_revision` и `failure_code` могут быть `null`; `handoff_preview` либо `null`, либо `{"reason": "<reason>"}`. Пагинации пока нет: `next_cursor` всегда `null`. Результат с `handoff_preview` — только preview; он не создаёт production escalation, назначение оператора, Dialog/ChatMessage или Outbox-запись. Ветки и архив редакций отсутствуют. Retrieval-метаданные добавляются в Части 8.

### Отправка и редактирование

- `POST /projects/{project_id}/agent/test-sessions/{test_session_id}/messages` создаёт пользовательское сообщение и ставит preview в очередь.
- `PATCH /projects/{project_id}/agent/test-sessions/{test_session_id}/messages/{message_id}` редактирует только последнее сообщение пользователя.

Оба запроса принимают `{"content": "..."}` и возвращают `202 Accepted`:

```json
{
  "status": "accepted",
  "operation_id": "a12c06cc-bca4-46f2-8b5a-e2b27a4c9d2b",
  "message_id": "9e46f64d-05d4-417d-9e72-53d0cf992fbf"
}
```

Редактирование заменяет последнее пользовательское сообщение, удаляет прежний ответ на него и повторно запускает только изменённый ход; предыдущие сообщения и ответы остаются контекстом. Для более раннего сообщения возвращается `409 test_message_not_editable`, для отсутствующего сообщения — `404 test_message_not_found`. Пока сообщение имеет статус `pending`/`processing`, отправка следующего сообщения отклоняется с `409 test_chat_operation_pending`; ожидающее последнее сообщение можно отредактировать. Отправка/edit при паузе или ожидающем pause отклоняется с `409 test_session_paused`; при ожидающем restart — с `409 test_chat_operation_pending`. При отклонении сообщение и job не создаются.

Job хранит только идентификаторы сессии, сообщения и прогона и принятую `draft_revision`, но не текст переписки. Обработка использует именно эту ревизию draft. Если до выполнения job версия изменилась и исходная ревизия уже недоступна, сообщение получает `status="failed"` и `failure_code="draft_revision_changed"`; новая конфигурация молча не подставляется. Для проверки результата клиент читает transcript; статус фоновой операции сам по себе не заменяет состояние сообщения.

`ScenarioRuntime` получает предшествующую `history`; LLM-узлы используют её при формировании ответа. При редактировании последней реплики в историю входят завершённые ходы до изменяемого сообщения, без удалённого сообщения и прежнего ответа.

### «Новый чат», пауза и возобновление

`POST /projects/{project_id}/agent/test-sessions/{test_session_id}/restart`, `/pause` и `/resume` не принимают body и возвращают `202 Accepted`:

```json
{
  "status": "accepted",
  "operation_id": "a12c06cc-bca4-46f2-8b5a-e2b27a4c9d2b"
}
```

Фактическое изменение выполняется фоновой job. Restart очищает сообщения текущего прогона и создаёт новый пустой `current_run_id` на актуальном draft, не создавая ветку или архив; если чат был на паузе, он остаётся на паузе. Пока restart ожидает выполнения, новые send/edit отклоняются; job старого прогона не может записать ответ в новый прогон. Pause действует после обработки job; принятые до паузы сообщения могут завершиться. Resume снимает паузу после выполнения job. Отправка на паузе отклоняется без создания сообщения или job.

### Статус фоновой операции

`GET /api/v1/operations/{operation_id}` возвращает `200 OK`:

```json
{
  "operation_id": "a12c06cc-bca4-46f2-8b5a-e2b27a4c9d2b",
  "status": "processing",
  "created_at": "2026-12-21T12:00:00Z",
  "updated_at": "2026-12-21T12:00:01Z",
  "error": null
}
```

Публичные статусы: `queued`, `processing`, `succeeded`, `failed`. Внутренние `pending`/`retrying` отображаются как `queued`, `completed` как `succeeded`, `dead_letter` как `failed`. При ошибке `error` содержит только безопасные `code` и `message`, без stack trace или внутреннего payload. Неизвестная операция возвращает `404 operation_not_found`; неизвестный внутренний статус — `500 operation_status_unavailable`.

### Ошибки и поведение интерфейса

Ошибки возвращаются в общем формате `{ "error": { "code", "message", "request_id", "details?" } }`; внутренние ошибки worker и payload не раскрываются. Доменные ошибки test-chat:

| HTTP | Код | Когда возникает |
|---|---|---|
| `404` | `test_session_not_found` | Текущая сессия отсутствует/истекла или указанный session ID не найден |
| `404` | `test_message_not_found` | Сообщение для edit не найдено |
| `404` | `operation_not_found` | Фоновая операция не найдена |
| `409` | `test_session_exists` | Чат уже создан; перечитать `/current` |
| `409` | `test_session_paused` | Чат на паузе или pause выполняется |
| `409` | `test_chat_operation_pending` | Идёт restart либо уже обрабатывается сообщение |
| `409` | `test_message_not_editable` | Целевое сообщение не последнее пользовательское |
| `422` | `invalid_agent_config` | Текущий draft не прошёл валидацию при send/edit |
| `500` | `operation_status_unavailable` | Невозможно безопасно представить статус операции |

После перезагрузки панели клиент получает `/current`, затем историю; если `/current` вернул `404`, создаёт чат, а при гонке `409 test_session_exists` повторно читает `/current`. После каждого `202` UI показывает ожидание и получает статус через `GET /operations/{operation_id}` и/или `test.operation.updated`; после terminal status перечитывает чат и историю. UI не считает операцию завершённой только по HTTP `202`, не позволяет отправлять сообщения на паузе или во время блокирующей операции, редактирует только последнюю пользовательскую реплику и ждёт завершения restart/pause/resume перед сменой отображаемого состояния. `handoff_preview` показывается как preview, а не как реальная эскалация.

Test sessions/messages изолированы от production `chat_sessions`, покупателей, лидов, каналов, `escalations` и Outbox. Сообщения и контекст текущего чата сохраняются в БД между перезагрузками, но удаляются при «Новом чате» или после 7 дней без пользовательской активности; чтение и polling не продлевают срок. Тестовые операции, включая текстовые payload фоновых задач, удаляются вместе с истёкшей тестовой сессией; глобальное 30-дневное хранение idempotency не должно сохранять текст переписки. Чтение сессии и сообщений синхронно; отправка/редактирование, restart, pause и resume фиксируются как durable jobs. Test-chat выполняет v2 LLM-узлы через production executor и биллинг проекта; токены и стоимость сохраняются в transcript. API-поддержка media/voice добавляется в Части 9, retrieval-метаданные — в Части 8.

`POST /agent/draft/validate` принимает `{"config": {...}}` и не сохраняет draft или не публикует release. При успешной проверке возвращает HTTP `200` и `{"valid": true, "warnings": [...]}`; ошибки конфига возвращаются с HTTP `422` и кодом `invalid_agent_config`. Предупреждение `incompatible` означает, что каталог явно помечает нужную capability модели как неподдерживаемую; оно блокирует публикацию. `unverified` означает, что поддержку нельзя подтвердить по каталогу или у LLM-узла не задан эффективный `model_id`; само по себе это предупреждение не блокирует публикацию. `unavailable` означает, что выбранная модель отсутствует в активном платформенном каталоге; публикация всё равно требует активной ценовой версии. Модельные настройки Agent применяются и к модели по умолчанию, и к model override LLM-узла; override заменяет только `model_id`. Массив `error.details` содержит объекты `{ "field": "<путь к полю или узлу>", "reason": "<причина>" }`; индексы массивов записываются как `[n]`, например `config.scenario_graph.scenarios[0].nodes[2].text_variants`.

Чтение требует `agents:read`, изменения — `agents:write`; доступ к проекту и tenant проверяются сервисами. Создание агента транзакционно проверяет `agent_create` entitlement и резервирует слот. Сохранение draft, валидация, публикация и rollback проверяют `configuration` entitlement: активная подписка или configuration grace period. Отсутствие разрешающей подписки возвращает `402`, превышение project/agent limit или неактивный проект — `403`. Полный draft/release config допускает только `prompt`, `tone`, `model_settings`, `skills`, `sales_rules`, `functions`, `response_settings` и `scenario_graph`; `agent_mode`, secret-like поля и credentials запрещены. `skills` — массив объектов `{id, name, description, instructions}`; инструкции хранятся как Markdown-текст, произвольный исполняемый код и credentials запрещены. Owner/admin проекта могут создавать, изменять и удалять свои скиллы и сценарии непосредственно в draft через полный `PATCH /agent/draft`; установка шаблона необязательна. Валидация конфигурации проверяет допустимые типы узлов для текущей части реализации; `model_settings` обязательны только если граф содержит LLM-узел и содержат выбранный `model_id`. Селекторы модели агента и LLM-узла используют только активный каталог `GET /llm/models` (`options_source: llm_model_catalog`). LLM-узел наследует `prompt`, `model_settings` и `skills` агента, но может переопределить модель собственным необязательным `model_id`; остальные настройки наследуются из release. Поле `allowed_tools`, если задано, содержит только ID зарегистрированных backend tools; пропущенное поле/пустой список запрещает tools. Реальные функции каталога и заявок реализуются в Частях 7 и 10. LLM-настройки принадлежат агенту/release; отдельные per-dialog model settings не поддерживаются.

`scenario_graph` v2 является текущей канонической схемой новых draft, устанавливаемых версий шаблонов и releases; все версии графа преобразуются к текущей схеме последовательными миграциями `N -> N+1`. Миграции формата семантически эквивалентны и не меняют `release_id` сессии или snapshot immutable release; runtime исполняет проверенное актуальное projection-представление. Ошибка миграции блокирует только неуспешный target и не меняет исходный config, release или активный указатель. Изменение поведения агента требует нового опубликованного release. Типы узлов, связи и допустимые переходы задаются Частью 6 [BACKEND_MVP_TZ.md](./BACKEND_MVP_TZ.md). Поле сценария `name` является необязательным для обратной совместимости и не влияет на runtime; новые графы конструктора задают непустой `name`, а для старых без него UI использует `id`. v2 сохраняет `match_mode` `all` (AND) / `any` (OR), типы текстовых совпадений `exact` и `partial`, и добавляет `semantic` и LLM-узлы. Для `semantic` сравниваются входящее сообщение и фразы из `conditions[].value`; `score = max(0, cosine_similarity) * 100`, порог по умолчанию 70, ниже порога условие ложно. Семантический режим не ищет по базе знаний/каталогу и не генерирует ответ. Группы сценариев служат только организацией и не влияют на выбор. Текстовые шаблоны содержат 1–5 вариантов; один вариант выбирается случайно с равной вероятностью. Если несколько независимых сценариев подходят событию, backend запускает один: с наивысшим `priority`, а при равенстве — с лексикографически меньшим `id`. Это правило диспетчеризации сценариев, а не встроенная возможность LangGraph; условные переходы внутри выбранного сценария задаются его графом. `condition`-узлы ветвятся по `true`/`false`; LLM-узел выбирает только объявленный в нём tenant-local outcome. Если совпадений нет, `response_settings.unmatched_action` определяет действие по умолчанию. Неисправимая ошибка, не позволяющая безопасно завершить сценарий, приводит к автоматической эскалации оператору. API принимает только валидируемую конфигурацию; произвольный код из графа не исполняется.

#### Agent draft/release API для frontend

Все пути ниже имеют префикс `/api/v1/projects/{project_id}/agent` и требуют Bearer JWT. Для чтения нужен `agents:read`; для сохранения, валидации и публикации — `agents:write`, доступ `MANAGE` к проекту и entitlement `configuration`.

| Запрос | Тело и заголовки | Успех |
|---|---|---|
| `GET /agent` | Без тела | `200 AgentStateRead`: `id`, `project_id`, `status`, `active_release_id`, `draft_revision`, `draft_config`, `draft_layout`; `ETag` содержит revision в кавычках |
| `GET /agent/releases/{release_id}` | Без тела | `200 AgentReleaseRead`: snapshot указанного релиза; требует `agents:read`, релиз вне проекта возвращает `404` |
| `PATCH /agent/draft` | `{ "config": AgentConfig, "layout"?: object \| null }`; обязательны `Idempotency-Key` и `If-Match: "<draft_revision>"` | `200 AgentStateRead` с новой `draft_revision` и `ETag`; `409 DRAFT_REVISION_CONFLICT` при устаревшей revision, `428 PRECONDITION_REQUIRED` при отсутствии/неверном `If-Match` |
| `POST /agent/draft/validate` | `{ "config": AgentConfig }`; `Idempotency-Key` не нужен | `200 {"valid": true, "warnings": [...]}`; ничего не сохраняет и не публикует |
| `POST /agent/publish` | Без тела; обязателен `Idempotency-Key` | `201 AgentReleaseRead`: `id`, `project_id`, `agent_id`, `version`, `snapshot`, `created_at` |

`PATCH /agent/draft` заменяет весь объект `config`, а не сливает отдельные поля. Допустимые ключи верхнего уровня: `prompt`, `tone`, `model_settings`, `skills`, `sales_rules`, `functions`, `response_settings`, `scenario_graph`. Layout передаётся отдельно: пропуск или `null` сохраняет прежний layout; `{}` очищает его; объект заменяет целиком. `GET /agent` возвращает активный `active_release_id`, но не snapshot активного релиза. Успешный `POST /agent/publish` возвращает snapshot нового immutable release и назначает его активным. Все существующие диалоговые сессии проекта переключаются на новый release. `active_scenario_id` и `active_node_id` сохраняются только если соответствующий сценарий и узел существуют и совместимы с проверенной projection нового release; иначе оба поля очищаются, и runtime безопасно начинает сценарий заново. История сообщений, переменные и `automation_paused` сохраняются; состояние сессии (`active`/`closed`) не меняется. **Текущая реализация очищает оба cursor-поля при каждой публикации; сохранение совместимого cursor — целевой контракт Части 6 и требует реализации и тестов.** При возобновлении сессии backend также сверяет её release с текущим активным и применяет то же правило совместимости cursor.

Для защиты от перезаписи draft устаревшим клиентом `GET /agent` возвращает монотонный `draft_revision` и `ETag: "<revision>"`. Клиент передаёт эту revision в `If-Match` при каждом `PATCH /agent/draft`; backend сравнивает её с текущей revision под блокировкой draft и увеличивает revision только при успешном сохранении. При несовпадении возвращается `409 DRAFT_REVISION_CONFLICT` с текущей revision, draft не изменяется. Отсутствующий или некорректный `If-Match` возвращает `428 PRECONDITION_REQUIRED`. Для повторного запроса с тем же `Idempotency-Key` условие `If-Match` входит в данные идемпотентности: исходный успешный ответ воспроизводится, а новый ключ с устаревшей revision конфликтует.

Чтобы восстановить опубликованную конфигурацию после перезагрузки интерфейса, Bitrix читает `active_release_id` через `GET /agent`, затем запрашивает snapshot через `GET /agent/releases/{release_id}`. Endpoint доступен только на чтение и не раскрывает релизы, принадлежащие другому проекту.

**Установка шаблонов.** Канонический endpoint `POST /agent/draft/template-installations` принимает `{ "template_id": "...", "version": 1, "confirm_replace"?: true }` и требует `agents:write`, доступа `MANAGE` к проекту и `Idempotency-Key`. Ответ содержит `installation_id`, тип, точную исходную версию, скопированные ID и актуальный draft revision. Для типа `agent` требуется `confirm_replace: true`: опубликованный `AgentConfig` заменяет весь draft config как стартовый пресет; отдельный `draft_layout` не меняется. Для типа `scenario` копируется сценарий или bundle в `scenario_graph` с новыми ID и обновлёнными внутренними ссылками; для типа `skill` в `skills` добавляется новый объект с новым ID. Установка любого типа создаёт независимую копию в draft и запись происхождения установки; source version не меняется. Тип определяется сохранённой версией шаблона, а не доверяется входному payload.

Owner/admin также могут собрать конфигурацию без шаблона: сценарии и группы задаются в `scenario_graph`, скиллы — в `skills`, через `PATCH /agent/draft`. Для сценариев сохраняются существующие проектные template endpoints и legacy installation route; они работают только с типом `scenario`. Общий каталог доступен только для чтения tenant-ам и возвращает опубликованные версии; все три типа общих шаблонов создаются и публикуются только platform admin через `platform:templates:write` и отдельную платформенную авторизацию.

Установленную копию можно менять обычным `PATCH /agent/draft`; правки не меняют исходный шаблон или другие установки. Публикация через `POST /agent/publish` создаёт неизменяемый snapshot текущего draft, но не очищает и не заменяет сам draft. После публикации `GET /agent` возвращает сохранённый draft; runtime не читает изменяемый draft. До публикации диалоги используют назначенный им release. Публикация переключает сессии проекта на новый release, поэтому следующее входящее событие в открытом диалоге исполняется с новой конфигурацией Agent и новыми навыками. Установка шаблона не выполняет автоматическое обновление, слияние или повторную синхронизацию существующих копий. Изменяющие запросы требуют `Idempotency-Key`; используются `agents:read` для чтения и `agents:write` для установки, редактирования и публикации.

`POST /agent/rollback` переключает `active_release_id` на выбранный существующий релиз и переводит все существующие диалоговые сессии проекта на него. `active_scenario_id` и `active_node_id` сбрасываются; история сообщений, переменные и `automation_paused` сохраняются, состояние сессии не меняется. При возобновлении сессии backend также сверяет её release с текущим активным и переключает устаревшую сессию. Rollback не меняет snapshots релизов, `agent_drafts`, записи `scenario_template_installations` или версии исходного шаблона. Поэтому после отката `GET /agent` возвращает переключённый `active_release_id` вместе с сохранённым актуальным draft; дальнейшее редактирование и публикация продолжаются с этого draft.

Пример полного `AgentConfig` для `PATCH /agent/draft` (для `POST /agent/draft/validate` тот же config передаётся в поле `config`):

```json
{
  "prompt": {"text": "Answer customer questions"},
  "tone": {"style": "helpful"},
  "model_settings": {"temperature": 0.2},
  "skills": [],
  "sales_rules": {},
  "functions": {},
  "response_settings": {"unmatched_action": "handoff_to_operator"},
  "scenario_graph": {
    "schema_version": 1,
    "groups": [{"id": "greetings", "name": "Greetings"}],
    "scenarios": [
      {
        "id": "greeting",
        "group_id": "greetings",
        "enabled": true,
        "priority": 100,
        "entry_node_id": "trigger",
        "nodes": [
          {"id": "trigger", "type": "trigger", "event": "message.received"},
          {
            "id": "condition",
            "type": "condition",
            "match_mode": "any",
            "conditions": [
              {
                "field": "event.text",
                "operator": "text_match",
                "match_type": "exact",
                "value": ["hello"]
              }
            ]
          },
          {
            "id": "reply",
            "type": "action",
            "action": "send_message",
            "text_variants": ["Hello!", "Good day!"]
          },
          {"id": "end", "type": "end"}
        ],
        "edges": [
          {"source": "trigger", "target": "condition"},
          {"source": "condition", "target": "reply", "branch": "true"},
          {"source": "condition", "target": "end", "branch": "false"},
          {"source": "reply", "target": "end"}
        ]
      }
    ]
  }
}
```

Схема `scenario_graph` v1 в примере выше — исторический формат исходных snapshots. При чтении и исполнении граф проходит цепочку миграций до текущей схемы; исходный immutable release не изменяется. Новые draft, шаблоны и releases используют текущую `schema_version` (v2 на старте Части 6). v2 сохраняет корневые `groups` и `scenarios`, включает детерминированные узлы и добавляет LLM-узлы с переходами по рёбрам, а также `match_type: "semantic"`.

LLM-узел имеет обязательные поля `id`, `type: "llm"`, `goal`, `completion_condition`, `outcomes`; необязательные `allowed_tools` и `extraction_schema`. `allowed_tools` содержит только ID зарегистрированных backend tools; пропущенное поле/пустой список запрещает tools. Каждый outcome имеет уникальные непустые `id` и `description`, заданные owner/admin в графе конкретного агента; это не глобальный каталог. Для каждого outcome требуется ровно одно исходящее ребро LLM-узла, у которого `branch` равен `outcome.id`; у `condition`-узла `branch` по-прежнему принимает `true`/`false`, у остальных узлов ветвления нет. Значения результата маршрутизации валидируются против outcomes исходного узла.

Для каждого платного LLM/embedding-вызова runtime передаёт `operation_id`, `account_id`, `project_id`, `model_id`, `price_version`, `period_start` и рассчитанный `maximum_cost`. Для обоих типов вызовов `price_version` выбирается по единственной активной цене на preflight, а не из release snapshot; новая активная цена применяется ко всем последующим вызовам существующих релизов без перепубликации. Выбранная версия используется и при settlement, и сохраняется в usage-записи; смена цены не влияет на уже начатый вызов или исторические usage. Сервер до передачи данных провайдеру выполняет entitlement check и атомарно резервирует `maximum_cost`. Для расчёта резерва используется точный `TokenCounter` выбранной модели и актуальная цена; отсутствие счётчика, цены или версии цены блокирует платный вызов. Фактический usage после ответа и settlement привязываются к тому же `operation_id`: подтверждённый отказ освобождает резерв, а неоднозначный timeout/ответ сохраняет его для сверки и reconciliation. Неизвестный tool ID или outcome, отсутствующий в схеме узла, не исполняется и переводит ход в безопасную диагностируемую ошибку.

Узел работает с release, на который ссылается сессия. Публикация переключает сессии проекта на новый release; при возобновлении устаревшая сессия выравнивается с активным release с применением правила совместимости cursor из §13. Поэтому следующее входящее событие открытого диалога использует новую конфигурацию Agent. Один ход ограничен 4 LLM-вызовами, 4 tool rounds, 66 шагами графа и timeout 30 секунд на один внешний вызов. Повтор допускается только для подтверждённой безопасной временной ошибки; extraction repair — одна попытка.

```json
{
  "id": "sales_step",
  "type": "llm",
  "goal": "Помочь клиенту определить подходящий товар",
  "completion_condition": "Потребность клиента достаточно ясна для выбранного маршрута",
  "outcomes": [
    {"id": "product_advice", "description": "Нужна рекомендация по товару"},
    {"id": "warranty_question", "description": "Вопрос о гарантии"}
  ],
  "allowed_tools": []
}
```

`extraction_schema`, если задана, объявляет плоский массив полей `{key, type, description, required}`. `key` уникален в узле; `type` — `string`, `integer`, `decimal` или `boolean`; `decimal` передаётся/хранится канонической десятичной строкой. Поля `required=true` должны иметь валидное значение для завершения этапа. Например, tenant может определить `product_type` или `clinic_name` типа `string`, а также `budget_max` типа `decimal` и `budget_currency` типа `string`; это tenant-defined поля, не специальные поля платформы. Модель возвращает `extracted_values` только для объявленных ключей; неизвестные ключи, несовпадающие типы и значения, запрещённые политикой данных, отклоняются и не сохраняются. Допустимые значения атомарно записываются в `dialog_variables` вместе с ходом: новое валидное значение заменяет прежнее для того же ключа, а пропущенный ключ сохраняет старое значение. Если валюта бюджета отсутствует, runtime использует однозначную валюту каталога/проекта; иначе запрашивает уточнение. Автоматическая конвертация не выполняется.

Фрагмент схемы узла:

```json
{
  "extraction_schema": [
    {"key": "product_type", "type": "string", "description": "Тип товара, который ищет покупатель", "required": true},
    {"key": "budget_max", "type": "decimal", "description": "Максимальный бюджет", "required": false},
    {"key": "budget_currency", "type": "string", "description": "Валюта бюджета в ISO 4217", "required": false}
  ]
}
```

Для маршрутизации runtime использует `stage_complete` и `outcome`: при `stage_complete=true` обязателен один объявленный `outcome`, и граф следует по его ребру в том же ходе; при `false` outcome отсутствует, LLM-узел возвращает ответ/уточнение, а runtime сохраняет cursor текущего сценария и узла до следующего входящего сообщения. Возобновление продолжает этот узел, не выбирая сценарий заново. Граф продолжает выполняться в том же ходе после выбранного outcome до завершения пути или явного ожидания пользователя. Извлечённые переменные являются типизированным состоянием диалога, не подтверждёнными коммерческими фактами и не источником цены/остатка. Узел наследует системный prompt и skills из закреплённого release; при наличии `model_id` на LLM-узле он выбирает модель для этого узла, иначе используется `model_settings.model_id` агента. `skills` находится рядом с графом на верхнем уровне `AgentConfig`; каждый объект навыка имеет уникальный `id`, `name`, `description` и Markdown-инструкции `instructions`. В каждый LLM-вызов передаются инструкции всех скиллов из release; отдельный вызов для выбора скилла не выполняется.

Извлечение не реализует поиск. Сопоставление свободного значения типа/названия с данными, актуальные цены и остатки, а также обработка результата поиска относятся к конкретному поисковому tool/domain (товарный каталог — Часть 7; другие бизнес-домены используют собственные функции и данные). При отсутствии однозначной валюты проекта/каталога бюджет уточняется; автоматическая конвертация не выполняется. Доменный tool отвечает за zero-result уточнение и multi-result выбор кандидата; общего платформенного candidate store нет.

**Редактирование групп.** Отдельных CRUD-эндпоинтов групп нет: добавление, переименование и удаление передаются заменой `config.scenario_graph` через `PATCH /agent/draft`. При переименовании изменяйте `name`, сохраняя `id`. Если меняется `id`, одновременно обновите `group_id` всех ссылающихся сценариев в том же полном config. Группу можно удалить, только если ни один сценарий на неё не ссылается; иначе валидация вернёт `422`. Группы нужны только для организации списка: они не влияют на сопоставление и выбор сценария. Среди совпавших включённых сценариев выбирается наибольший `priority`, при равенстве — лексикографически меньший `id`.

**Ошибки.** Все ошибки имеют обёртку `{"error": {"code", "message", "request_id", "details"?}}`. Ошибки структуры HTTP-запроса возвращают `422` с кодом `validation_error`; ошибки конфигурации — `422` с `invalid_agent_config`. Каждый элемент `details` содержит `field` (путь к полю/узлу) и `reason`. Например:

```json
{
  "error": {
    "code": "invalid_agent_config",
    "message": "Invalid scenario_graph",
    "request_id": "5a57a564-3840-47e2-90ca-258c07e86295",
    "details": [
      {
        "field": "config.scenario_graph.scenarios[0].nodes[2].action.text_variants",
        "reason": "List must contain at least one item"
      }
    ]
  }
}
```

Также возможны `401` (аутентификация), `402` (entitlement), `403` (права/доступ к проекту), `404` (ресурс не найден или недоступен tenant), `409` (конфликт или повтор `Idempotency-Key` с другим телом) и `500` (неожиданная ошибка).

Общий каталог `/templates` возвращает только опубликованные платформой шаблоны типов `agent`, `scenario` и `skill`; чтение требует tenant scope `agents:read`. Создавать, редактировать draft-версии и публиковать все типы общих шаблонов может только администратор платформы через отдельную платформенную авторизацию и `platform:templates:write`; tenant-роли `owner`/`admin` не дают этих прав. Проектные шаблоны сценариев принадлежат конкретному `project_id`: создавать, редактировать draft-версии и публиковать их могут `owner`/`admin` этого проекта с `agents:write`; чтение требует `agents:read` и доступа к проекту. Установка шаблона в draft агента требует `agents:write` и доступа к проекту. Для типа `agent` `confirm_replace: true` обязателен и означает полную замену `agent_drafts.config`; для типа `scenario` или `skill` установка добавляет независимую копию только в соответствующую часть (`scenario_graph` или `skills`). Каждая установка атомарно обновляет draft и создаёт запись `template_installations`, связанную с `(project_id, agent_id)` и точной опубликованной версией. Запись хранит `installation_id`, тип, источник и скопированные ID; один draft может иметь несколько установок. Новая версия шаблона не обновляет копии автоматически. Все изменяющие операции требуют `Idempotency-Key`; доступ к чужому project-scoped шаблону возвращает маскирующий `404`.

Существующие модели и маршруты шаблонов сценариев реализованы и описаны в OpenAPI. Расширение общего каталога типами `agent` и `skill`, generic API `/templates`, поле `skills` в `AgentConfig` и generic installation provenance входят в текущий scope спецификации и требуют реализации. Все изменяющие операции используют `Idempotency-Key`. Tenant-доступ проверяется через `agents:read`/`agents:write` и принадлежность к проекту; общим каталогом управляет только platform admin с отдельным `PLATFORM_ADMIN_API_KEY` (минимум 32 символа), который передаётся как Bearer credential. Если ключ не настроен, platform-admin API возвращает `503`; неверный или отсутствующий ключ — `401`.

API endpoints для подключения фронтенда:

| Method | Path | Назначение |
|---|---|---|
| `GET` | `/api/v1/projects/{project_id}/channels` | Список каналов проекта без credentials |
| `GET`, `PUT` | `/api/v1/projects/{project_id}/secrets` | Просмотр metadata секретов и зашифрованная запись/обновление значений; plaintext не возвращается |
| `POST` | `/api/v1/projects/{project_id}/channels/connect` | Подключение provider adapter; в текущей реализации поддерживается только MAX |
| `POST` | `/api/v1/projects/{project_id}/channels/max/connect` | Legacy MAX connect, сохранён для совместимости |
| `GET`, `PUT` | `/api/v1/projects/{project_id}/catalog/source` | Просмотр и настройка авторитетного источника/mapping |
| `POST` | `/api/v1/projects/{project_id}/catalog/imports` | Создание draft/manifest (`201`), перед загрузкой частей |
| `POST` | `/api/v1/projects/{project_id}/catalog/imports/{import_id}/start` | Асинхронный запуск pipeline (`202`) |
| `GET` | `/api/v1/projects/{project_id}/catalog/imports/{import_id}` | Статус, статистика и ошибки импорта |
| `GET` | `/api/v1/projects/{project_id}/catalog/products` | Список/поиск товаров с фильтрами и пагинацией |
| `GET` | `/api/v1/projects/{project_id}/catalog/products/{product_id}` | Карточка товара и актуальность коммерческих данных |
| `GET`, `PATCH` | `/api/v1/projects/{project_id}/catalog/settings` | TTL цены/остатка, собственная revision, catalog_revision, активное поколение и разрешённые атрибуты фильтрации |
| `GET` | `/api/v1/projects/{project_id}/catalog/generations` | Список поколений своего проекта, limit 20/100, UUID cursor |
| `GET` | `/api/v1/projects/{project_id}/catalog/search` | Бесплатный keyword/SKU поиск с фильтрами и ограниченным cursor |
| `POST` | `/api/v1/projects/{project_id}/catalog/search` | Оплачиваемый semantic/hybrid поиск: 202 operation_id, результат через /operations/{id} |
| `GET`, `POST` | `/api/v1/projects/{project_id}/knowledge/documents` | Список документов и создание документа из готового файла общего приёмника. POST принимает JSON {upload_id,title?,replaces_document_id?} и возвращает `202 Accepted` с `document_id`, `operation_id`, `version` и `status=processing`. Лимиты БЗ: 50 МБ (50 000 000 байт) на файл; 100 документов на проект; 500 000 символов извлечённого текста; PDF до 500 страниц; DOCX до 10 МБ (10 000 000 байт) после распаковки; одновременно до 3 обработок на проект; обработка до 300 секунд. Превышение размера возвращает `413 knowledge_document_limit_exceeded`, квоты документов — `409 knowledge_document_quota_exceeded`; неподдерживаемый формат — `415 knowledge_document_format_unsupported`. |
| `GET`, `DELETE` | `/api/v1/projects/{project_id}/knowledge/documents/{document_id}` | GET возвращает `id`, `source_key`, `filename`, `format`, `size_bytes`, `checksum_sha256`, `version`, `status`, `error_code`, `operation_id`, временные метки и `source_metadata`; закрытый `storage_key` никогда не возвращается. DELETE требует `If-Match` версии документа и удаляет все версии с тем же `source_key`, их chunks и поисковые представления; возвращает `202` с operation_id. |
| `GET`, `PATCH` | `/api/v1/projects/{project_id}/knowledge/settings` | Совместимый alias общей embedding-настройки. DTO включает `revision`, embedding model id/version, active generation и `rag_mode` (`always`/`auto`/`on_demand`, default `auto`), `search_type` (`vector`/`keyword`/`hybrid`, default `vector`), `relevance_threshold` (0..1, default 0.7), `max_chunks` (1..5, default 5), `max_chunk_chars` (1..1200, default 1200), `token_budget` (1..4000, default 4000). PATCH требует `If-Match` и `Idempotency-Key`; изменение любых settings увеличивает общую revision, но само по себе не запускает перестройку и не меняет указатель active generation. |
| `POST` | `/api/v1/projects/{project_id}/knowledge/reindex` | Требует `If-Match` и `Idempotency-Key`; создаёт generation и ставит задачу в очередь `knowledge_reindex` (для обработки нужен worker `uv run ai-seller-worker --queue knowledge_reindex`). При отсутствии активных документов с непустым текстом возвращает `422 knowledge_documents_required` и ничего не ставит в очередь. Чанки формируются максимум по 4 000 символов с overlap 400 символов; при разбиении предпочтительны границы абзацев. Размерность фиксируется по реальному embedding-ответу; отдельные probe-вызовы не выполняются. |
| `GET` | `/api/v1/projects/{project_id}/knowledge/generations/{generation_id}` | Возвращает статус, прогресс, размерность и ошибку generation. Generation доступна только в рамках своего проекта. |
| `POST` | `/api/v1/projects/{project_id}/knowledge/generations/{generation_id}/cancel` | Запрашивает отмену generation в статусе `building`; worker останавливается между batch и удаляет только точки/чанки этой project-generation. |

Endpoints для leads и analytics фиксируются в соответствующих частях ТЗ. Все endpoints реализуются только вместе с соответствующими application services; не добавлять заглушки или переносить доменную логику в роутеры. Для длительного импорта или обработки документа возвращается `202` и operation ID. Секреты channel credentials никогда не возвращаются в read DTO.

### База знаний: контракт Части 8, шаг 1

Шаг 2 реализует GET списка/карточки и POST JSON с upload_id, возвращающий 202, Location и operation_id. Байты принимаются только общим /uploads по контракту ниже. Оригиналы находятся в общем UPLOAD_STORAGE_ROOT (совместимый alias CATALOG_UPLOAD_STORAGE_ROOT). Задания knowledge_document_process остаются в knowledge_documents до реализации extraction на шаге 3. DELETE и полный runtime RAG относятся к следующим шагам. Для TXT поддерживается UTF-8 с BOM; лимит документов — минимум 100 и тарифа.

Это целевой контракт для реализации загрузки и runtime в следующих шагах; наличие описания не означает готовность соответствующих routes. Префикс путей — `/api/v1/projects/{project_id}`. GET требует права чтения проекта, POST/DELETE/PATCH — `ProjectPermission.MANAGE`. Tenant scope и права проверяются до idempotent replay; чужой ресурс возвращает `404`. Изменяющие команды требуют `Idempotency-Key`; повтор того же ключа с другим содержимым — `409`.

Логический документ определяется `(project_id, source_key)`; `source_key` — непрозрачный идентификатор, а не путь хранилища. `document_id` идентифицирует неизменяемую версию в `kb_documents`. POST JSON принимает `upload_id` готового файла общего приёмника, необязательные `title` и `replaces_document_id`. Готовый файл атомарно закрепляется за документом и не может быть повторно прикреплён другим Idempotency-Key. Документ использует тот же оригинал без повторной передачи или копирования байтов. При замене сервер сохраняет source_key заменяемой версии и атомарно выделяет следующий version; `If-Match: "<version>"` защищает замену текущей версии. Новый файл создаёт новый source_key и version=1. Исходные байты, checksum и извлечённый текст принятой версии не перезаписываются. Старая активная версия остаётся доступной до успешной индексации замены; ошибка замены не уничтожает её. Chunk.document_id уже указывает точную версию; chunk.version не вводится.

`DocumentRead`: `id`, `source_key`, `filename`, `title`, `format`, `size_bytes`, `checksum_sha256`, `version`, `status`, `error_code`, `operation_id`, `source_metadata`, `created_at`, `updated_at`. Для legacy-документов без оригинала format/size/checksum могут быть null; source_metadata всегда объект, по умолчанию {}. `content` и `storage_key` в DTO отсутствуют. `source_metadata` содержит только разрешённые display-поля источника: название и номер страницы/раздел; URL и HTML из документа не исполняются. Ссылки на источник строятся backend по document_id и chunk_id с проверкой проекта.

GET documents возвращает `{items:[DocumentRead],next_cursor}`; limit по умолчанию 20, максимум 100; cursor непрозрачный, порядок `(created_at,id)`. GET document возвращает DocumentRead и ETag версии. POST документа возвращает `202` и `{document_id,version,status:"processing",operation_id}`, `Location` указывает `/api/v1/operations/{operation_id}`. DELETE немедленно исключает логический документ и его версии из retrieval, запускает durable очистку оригиналов/chunks/индексов, возвращает `202` с operation_id. Повтор удаления с тем же ключом возвращает исходную операцию. Поздние jobs не могут восстановить удалённые данные.

Статусы документа: `pending → processing → active|failed`, прежняя версия после активации замены — `archived`. Статусы операции: queued, processing, succeeded, failed (общий ресурс operations); ответ содержит прогресс, безопасный error_code и время завершения, без traceback, локальных путей и provider-секретов. Ошибки: `knowledge_document_limit_exceeded`, `knowledge_document_format_unsupported`, `knowledge_document_empty`, `knowledge_document_parse_failed`, `knowledge_document_timeout`. До приёма отклоняется превышенный размер (413) и неподдерживаемый формат (415); обнаруженные после приёма нарушения завершают операцию ошибкой. PDF без извлекаемого текста не вызывает неявный OCR.

Согласованные пределы: 50 МБ = 50 000 000 байт на файл, один upload_id на POST документа, 100 логических документов на проект (замена не занимает новый слот); 500 000 Unicode-символов извлечённого текста на версию, PDF до 500 страниц; DOCX — суммарно до 10 000 000 распакованных байт всех ZIP entries. При превышении распаковка прекращается. Одновременно выполняется максимум 3 обработки на проект; остальные ожидают в bounded очереди. Extraction ограничен 300 секундами фактического исполнения. Эти ограничения независимы от вложений чата.

RAG: `auto` разрешает retrieval по решению runtime/LLM, `always` выполняет его перед ответом LLM-узла, `on_demand` — только в явной точке вызова. Типы поиска: vector/keyword/hybrid. Порог 0.7 применяется как rankingScoreThreshold в диапазоне [0,1] и не является вероятностью правильности. Максимум 5 возвращаемых фрагментов по 1200 Unicode-символов; это обрезка retrieval, а не изменение чанкинга индекса (4000/400). Бюджет RAG-контекста — 4000 токенов на ответ, дополнительно ограниченный остатком окна модели после инструкций, истории, tools и резерва ответа. Максимум один уникальный поиск на ответ; prefetch и tool используют общий результат, повтор не оплачивается. При отсутствии активного поколения инструмент возвращает not_ready/knowledge_generation_not_ready без скрытого переключения на другой платный поиск.

RAG PATCH является частичным: отсутствующие поля, в том числе embedding-пара, сохраняются. Общая revision/ETag используется обоими aliases settings; отсутствие If-Match — 428, конфликт — 409, неизвестные поля/выход за пределы — 422. Пустой PATCH сохраняет действующую семантику инициализации embedding default. Новая revision копирует RAG из текущей, активация generation обновляет только pointer актуальной revision и не возвращает устаревшие RAG-поля из снимка rebuild.

Индексирование: сначала существующий estimate с domains=["knowledge"] и If-Match общей настройки, затем явный запуск reindex с Idempotency-Key и подтверждённым максимальным бюджетом в Dancoin (десятичная строка). При изменении состава версий, модели/revision или росте оценки требуется новое подтверждение до paid calls. Estimate не создаёт reservation и не фиксирует цену. Admission проверяет entitlement, доступность модели и бюджет; каждый вызов использует существующие reservation/usage/settlement с актуальным тарифом, включая нулевую ставку. Сумма резервов/списаний не превышает подтверждённый бюджет; при недостатке остатка операция прекращается до следующего вызова. Неоднозначный исход не порождает слепой повтор и повторное списание. Runtime-поиск также проходит обычный admission и лимит одного вызова; отдельную фиксированную цену контракт не обещает.

### Единый приёмник файлов

Все байты каталога, БЗ и будущих файлов принимает только `/api/v1/projects/{project_id}/uploads`. Формат файла не добавляет новый endpoint. Приёмник не исполняет содержимое; content_type клиента носит описательный характер, фактический тип и допустимость проверяет потребитель. Общий private root — UPLOAD_STORAGE_ROOT; CATALOG_UPLOAD_STORAGE_ROOT остаётся совместимым именем той же настройки и по умолчанию указывает /var/lib/ai_manager/uploads. Старые уже сохранённые документы без source_metadata.upload_id сохраняют legacy KNOWLEDGE_STORAGE_ROOT.

| Метод | Путь относительно проекта | Результат |
|---|---|---|
| POST | /uploads | 201: upload_id, purpose, revision/ETag, part_size, total_parts, expires_at |
| GET | /uploads/{upload_id} | Состояние, accepted_parts/missing_parts, received_size, безопасный error_code и ETag; без storage_key |
| PUT | /uploads/{upload_id}/parts/{part_number} | Бинарное тело application/octet-stream, X-Part-SHA256 и Idempotency-Key; 201 либо 200 при идентичном повторе |
| POST | /uploads/{upload_id}/complete | Пустое JSON {}, If-Match upload revision и Idempotency-Key; 202 operation_id для сборки и проверки SHA-256 |

Новый самостоятельный файл: `POST /uploads` с `If-Match: "0"`, Idempotency-Key и JSON `{purpose:"file",filename,content_type,size_bytes,sha256}`. purpose по умолчанию file; расширение не ограничено перечнем форматов БЗ/каталога. Файл каталога: тот же endpoint с `{purpose:"catalog",import_id,file_key,content_type}`, If-Match revision импорта; размер и checksum берутся из его manifest. Ранее существовавшие `/catalog/imports/{import_id}/uploads` и `/catalog/uploads/...` удалены из routes; все клиентские вызовы используют общий путь.

Общая загрузка использует проверенные streaming/parts/assemble, права проекта, идемпотентность, TTL и докачку прежнего транспорта. Импорт каталога продолжает свой прежний конвейер. Самостоятельный файл после complete проходит upload_verify в существующей очереди catalog_upload и становится ready или failed; затем потребитель использует upload_id. БЗ вызывает POST /knowledge/documents с этим upload_id. Клиентский компонент автоматически выполняет передачу/докачку/проверку и прикрепление после одного выбора файла пользователем; технические команды не требуют ручных действий в интерфейсе.

Общие пределы из настроек транспорта по умолчанию: файл 64 MiB, часть 8 MiB, срок 24 часа, квота проекта 1 GiB и аккаунта 4 GiB, резерв x3 для частей/сборки/временной записи. Резерв един для manifest каталога и самостоятельных/закреплённых файлов, без двойного учёта каталоговых сессий. БЗ дополнительно проверяет собственные согласованные 50 000 000 байт и остальные пределы документа при прикреплении/обработке. Свободные незакреплённые файлы после TTL очищаются; прикреплённые к документам оригиналы защищены от TTL cleanup. Старые каталоговые сессии, ID и байты сохраняются миграцией 20270110_shared_uploads. Физические имена catalog_upload_sessions/parts оставлены для совместимости существующих FK и данных; отдельные таблицы транспорта БЗ не создаются.

### Извлечение текста и подготовка chunks — Часть 8, шаг 3

После принятия документа durable job knowledge_document_process из очереди knowledge_documents извлекает текст и сохраняет подготовленные chunks. Обработчик включён в существующий jobs/knowledge_reindex.py и зарегистрирован для production/development и общей background очереди. Платных embedding-вызовов на этом этапе нет; активное поисковое поколение не переключается. Состояние документа active означает готовность извлечённого текста к индексированию; замена не архивирует прежнюю версию до переключения поколения.

PDF разбирается pypdf, DOCX — python-docx, TXT — потоковым UTF-8/UTF-8 BOM decoder. OCR, исполнение содержимого и загрузка ссылок отключены. Обработка выполняется в отдельном завершаемом процессе: до 300 секунд на чтение/разбор/redaction/chunking, 512 MiB памяти по умолчанию (KNOWLEDGE_PARSE_MEMORY_BYTES; OS hard limit Windows Job Object/Linux RLIMIT_AS), до 500 страниц PDF, до 10 000 000 суммарных реально распакованных байт DOCX, до 500 000 символов текста. Дополнительные ресурсные предохранители: 20 000 непустых source blocks, 8 MB результата между процессами, глубина DOCX таблиц до 16. Одновременно не более трёх разборов на проект; остальные возвращаются в queued без расходования attempts. При отмене/тайм-ауте дочерний процесс принудительно завершается.

Redaction действующей политикой секретов/PII применяется до сохранения обработанного текста, chunks, передачи embeddings и текстовой поисковой проекции. Сохраняются страница PDF, раздел/абзац/ячейка DOCX либо исходный диапазон символов TXT. Смещения text_start/text_end и span_start/span_end относятся к redacted Unicode-тексту; исходная страница/абзац/диапазон TXT сохраняют привязку к оригиналу. Название и версия разрешаются через неизменяемый document_id, без второго поля версии в chunks.

У chunk сохраняются SHA-256 content_hash и source_metadata; ID source chunks детерминирован по проекту, версии документа, позиции и хешу. Source chunks имеют generation_id=NULL; поколения получают отдельные chunks с теми же provenance/hash и собственными generation_id. Splitter сохраняет границы абзацев/слов, ограничивает длину 4000 символами и консервативным UTF-8 byte budget с запасом 32 под окно embedding-модели (максимум 4000). Это не точный provider tokenizer и не платный probe. Overlap до 400 символов, для коротких фрагментов уменьшается. Runtime RAG token_budget ограничивает сборку контекста и не меняет оплачиваемые batches текущего индексирования.

Повтор уже завершённого задания не создаёт дубликатов. Ошибка обработки переводит документ в failed; GET operations возвращает failed и безопасный error.code, даже если само задание штатно завершило обработку ошибки. Исчерпание retries также закрывает processing. Коды: knowledge_document_corrupt, knowledge_document_format_unsupported, knowledge_document_protected, knowledge_document_empty, knowledge_document_pdf_no_text, knowledge_document_encoding_unsupported, knowledge_document_limit_exceeded, knowledge_document_timeout, knowledge_document_resource_limit, knowledge_document_resource_limit_unavailable, knowledge_document_checksum_mismatch, knowledge_document_original_unavailable, knowledge_document_token_limit_invalid, knowledge_document_processing_failed, knowledge_document_project_inactive. В API не раскрываются traceback, пути storage или исходные фрагменты ошибок библиотек.
### Billing

Эти endpoints входят в контракт Части 4 по API из Части 2.5:

| Method | Path |
|---|---|
| `GET` | `/api/v1/billing/plans` |
| `GET` | `/api/v1/billing/subscription` |
| `GET` | `/api/v1/billing/dancoin` |
| `POST` | `/api/v1/billing/subscription/change` |
| `POST` | `/api/v1/billing/checkout` |
| `POST` | `/api/v1/billing/dancoin/purchase` |
| `POST` | `/api/v1/billing/refund-requests` |
| `GET` | `/api/v1/billing/invoices` |
| `GET` | `/api/v1/billing/usage` |

Форматы внешнего LLM API задаются только серверными настройками подключения, независимо от домена и имени модели. `LLM_TOOL_PROTOCOL=tools|functions` выбирает `tools/tool_calls` либо `functions/function_call` (аргументы assistant-вызова передаются объектом, результат — с ролью `function`). `LLM_STRUCTURED_OUTPUT_FORMAT=json_object|json_schema|json_schema_inline` выбирает обычный JSON, JSON Schema в обёртке `json_schema` либо inline-поля `schema`/`strict`. `LLM_TOKEN_COUNTER_PROTOCOL=disabled|tokens_count|context_budget` выбирает отключённый счётчик, точный счётчик `POST /tokens/count` либо явный режим резервирования по контекстному окну модели. Defaults: `tools`, `json_object`, `disabled`. При `disabled` runtime не отправляет генерацию; автоматического переключения между режимами нет. `context_budget` требует положительного `context_window_tokens` в реестре модели: оценка UTF-8 длины с запасом используется только для ограничения prompt/history, а денежный резерв покрывает полное контекстное окно и максимальный output. Для ставок long-context резерв покрывает оба диапазона цен. Списание и usage используют исключительно фактические input/output tokens провайдера; отсутствующий usage или превышение предела считается неоднозначным исходом без автоматического повтора. Эти поля не входят в tenant API, draft или release; API, основной LLM и embedding factories используют общие настройки подключения. Billing и backend-политика инструментов едины для всех поддерживаемых моделей.

Синхронизация моделей извлекает объявленные `context_length`/`context_window_tokens`, поддержку tools/temperature и embedding-тип из метаданных провайдера. Для нескольких live-маршрутов берётся минимальное известное контекстное окно и общая поддержка параметров; при неполных данных возможность не угадывается. Уже заданные администратором capabilities сохраняются, отсутствующие дополняются. Исходные тарифы и метаданные провайдера сохраняются в `provider_metadata`; они не переводятся автоматически в Dancoin. Новые модели остаются неактивными со ставками `-1`, включая модели с внешней нулевой ценой. Нулевая ставка Dancoin назначается явно и проходит обычные entitlement/admission/reservation/usage/settlement.

Активная ставка в локальном реестре не доказывает доступность модели у настроенного провайдера. OpenAI-совместимый runtime проверяет выбранный ID через `GET /models` до history/token preflight и резервирования Dancoin. Каталог кэшируется на 60 секунд в процессе и разделяется по URL, OAuth-профилю и fingerprint ключа; кэш ограничен одним профилем, конкурентные запросы объединяются. Отсутствие ID даёт `model_unavailable`, без генерации/embeddings и без автоматического выбора замены. Недоступность или некорректный ответ каталога считаются временной ошибкой; отказ доступа к каталогу — ошибкой настройки подключения. После истечения TTL ошибка чтения не заменяется устаревшим успешным каталогом. Стандартный ответ провайдера `model_not_found` также закрывает вызов и сбрасывает кэш.

Ошибки модели, подключения, model settings, незаданной цены и token counter, явно помеченные `retryable=false`, сразу переводят durable job в существующий terminal/dead-letter путь, сохраняя завершение операции и эскалацию входящего сообщения. Повторы временных ошибок сохраняют прежний backoff. В журнале worker фиксируются безопасные `error_code` и `retryable`. Эти проверки не меняют draft/release, выбор модели проекта или активное поколение индекса.

### LLM API

LLM endpoints имеют Swagger-тег `LLM`. `GET /llm/models` возвращает активный tenant-каталог; provider discovery и синхронизация доступны только platform admin.

| Method | Path |
|---|---|
| `GET` | `/api/v1/llm/models` (optional `capability=embeddings` filter) |
| `GET` | `/api/v1/llm/provider-models` |
| `POST` | `/api/v1/llm/models/sync` |
| `GET` | `/api/v1/llm/admin/models` |
| `PUT` | `/api/v1/llm/admin/models/pricing` |
| `PATCH` | `/api/v1/llm/admin/models/capabilities` |
| `GET` | `/api/v1/billing/usage` |

`GET /llm/models` требует `billing:read` и active account membership и возвращает только активные модели. `GET /llm/provider-models`, `POST /llm/models/sync` и маршруты `/llm/admin/models/*` требуют `PLATFORM_ADMIN_API_KEY`. Синхронизация создаёт новые модели неактивными со ставками `-1`; существующие цены и статус активности автоматически не меняются. `0` — явно заданная бесплатная ставка; `-1` — ставка не задана, поэтому модель недоступна tenant-каталогу. Цены задаются отдельно через `/llm/admin/models/pricing`, capabilities — через `/llm/admin/models/capabilities`; изменения цены создают новую версию. Балансы пользователей при синхронизации и настройке тарифов не меняются. `GET /billing/usage` остаётся в разделе billing и дополнительно показывается в Swagger-разделе `LLM`, поскольку включает учёт токенов и стоимости моделей.

`GET /llm/admin/models` возвращает все версии каталога, включая неактивные и `provider_metadata`. `PUT /llm/admin/models/pricing` принимает `model_id`, `input_price_per_1k`, `output_price_per_1k` и, при необходимости, `long_context_threshold_tokens` вместе с обеими long-context ставками; цены задаются в Dancoin за 1 000 токенов. Эндпоинт применяется и к embedding-моделям из того же каталога. Отдельного поля `activate` нет: версия активируется автоматически, когда все обязательные ставки заданы как неотрицательные значения; `-1` означает незаданный тариф, и новая версия остаётся неактивной. После активации новой ценовой версии она применяется ко всем последующим LLM- и embedding-вызовам существующих релизов без перепубликации. Версия выбирается один раз на preflight и сохраняется в usage; уже выполняющийся вызов и исторические записи остаются привязаны к прежней версии. `PATCH /llm/admin/models/capabilities` принимает `{"model_id": "...", "capabilities": {...}}`; поддерживаемые ключи — `temperature`, `tools`, `embeddings` и `context_window_tokens`. Значение `null` удаляет capability, чтобы она считалась непроверенной.

Проверки тарифов и баланса выполняются через Entitlements Engine; тарифные значения и коммерческие параметры не фиксируются этим API draft. Внешний payment adapter на локальных проверках заменяется fake.

Доступ к чтению требует scope `billing:read` и активного membership в account; читать могут все роли account. Изменения требуют `billing:write` и доступны только `owner`/`admin`. Tenant берётся из principal, переданный клиентом `account_id` не используется. Все POST-маршруты требуют `Idempotency-Key`.

`GET /billing/plans` возвращает активные тарифы и пакеты Dancoin. Тарифные цены читаются из `TariffPlan.billing_options.periods` и не задаются в API или коде. Формат одного элемента:

```json
{
  "code": "monthly",
  "months": 1,
  "amount": "<configured decimal amount>",
  "currency": "<configured ISO 4217 code>",
  "dancoin_grant_amount": "<configured decimal amount>"
}
```

`code` уникален в пределах тарифа; `months` — положительное целое число; денежные значения должны иметь не более двух знаков после запятой; `currency` — трёхбуквенный код в верхнем регистре. `dancoin_grant_amount` необязателен и по умолчанию равен нулю. Тариф без настроенных periods показывается без доступных вариантов оплаты. Неверно настроенный непустой каталог возвращает `503`, а неизвестный для тарифа period — `422`.

`POST /billing/subscription/change` принимает `tariff_plan_id` и `billing_period_code`, сохраняет ожидающую смену и дату её действия на конец текущего периода. Это не создаёт оплату и не меняет текущие entitlements. `POST /billing/checkout` принимает те же поля и возвращает `202` с invoice и pending payment; смена тарифа активируется только после подтверждённого успешного платежа и наступления оплаченного периода, без proration. Для первичной подписки период начинается при checkout. Каталог Dancoin покупается через `POST /billing/dancoin/purchase` с `package_id`; маршрут также возвращает pending payment.

В `local`, `development` и `test` checkout использует fake payment provider, который создаёт только pending payment. Успешный provider event подаётся напрямую в payment service в тестах; HTTP-маршрута для генерации такого события нет. Fake provider запрещён в `staging` и `production`; реальные payment credentials/списания в этот объём не входят.

`POST /billing/refund-requests` принимает `payment_id` и краткую причину, создаёт только pending request и запись аудита. Деньги не возвращаются, решение администратора и изменение статуса запроса в этот API-объём не входят. Причина очищается от распознаваемых ПДн перед сохранением.

`GET /billing/dancoin`, `/billing/invoices` и `/billing/usage` используют cursor pagination (`limit` по умолчанию 50, максимум 100); usage можно ограничить timezone-aware `since`/`until`. Ответы ограничиваются account principal. `GET /llm/models` показывает только активные модели и их настроенные цены; этот каталог используется tenant-интерфейсом для выбора модели и отображения стоимости. Сырой список моделей настроенного LLM-провайдера доступен только platform admin через `GET /llm/provider-models`; обнаружение модели не включает её в tenant-каталог — доступность и цены задаются отдельно.

### Каталог: контракт Части 7, шаг 1

Практический контракт шага 9 для фронтендера: [PRICES_BITRIX_CONTRACT.md](PRICES_BITRIX_CONTRACT.md). Он задаёт последовательность мастера, проверяемые JSON-примеры, отдельные ревизии, resume, polling, error handling и границы BFF. Машиночитаемые схемы доступны в актуальном `/openapi.json`; Битрикс не обращается к Meilisearch или PostgreSQL напрямую.

Статус после шага 3: к upload API добавлены `POST /imports/{id}/start`, `GET /imports/{id}/errors` и `GET /imports/{id}/errors/export`. Start запускает полный разбор и проверку в staging, завершаясь статусом validated, а не публикацией товаров. Финализация, настройки TTL коммерческих полей, товары/поиск/reindex и tools ниже остаются следующими шагами. Наличие готового upload или validated staging не означает сохранённый каталог. Этот раздел уточняет краткую таблицу catalog endpoints выше и [план Части 7](PART_7_IMPLEMENTATION_PLAN.md).

#### Доступ, версии и общие типы

- Все пути ниже имеют префикс `/api/v1/projects/{project_id}/catalog`. Python backend проверяет JWT scopes и актуальный доступ к проекту; account role личного аккаунта не предоставляет доступ к чужому проекту.
- Чтение требует `projects:read` и проектного доступа. Настройки источника/политики, upload, импорт, отмена и reindex требуют `projects:write`, project MANAGE (owner/admin) и entitlement `configuration`. Operator читает каталог/статусы, но не изменяет их. Оплачиваемый semantic/hybrid search дополнительно проверяет entitlement `llm_call` и баланс в backend; знание product/import/upload ID не даёт прав.
- Реализованное чтение каталога оператором использует его существующий `dialogs:read` и отдельный `require_catalog_read_access`: обязательны active account membership и назначение `project_operators` именно на этот проект. Глобальные `projects:read`/project READ оператору не выдаются. Создание импорта дополнительно проверяет entitlement `catalog_import`; остальные команды загрузки проверяют `configuration` до idempotent replay.
- Изменяющие JSON DTO запрещают неизвестные поля. Клиент не передаёт `project_id` в body, storage paths, SQL, raw Meilisearch filter, index name, embedding space, task UID, credentials или статус результата. Revision — положительный integer; виртуальный отсутствующий source/settings имеет revision 0.
- `GET source/settings/import/upload` возвращает `ETag: "<revision>"`. `PUT source`, `PATCH settings/mapping`, запуск/отмена импорта и reindex требуют `If-Match`; нет заголовка — 428, устаревший — 409. Для создания ресурса revision отсутствует; PUT нового source/settings использует `"0"`. Загрузка независимых частей не требует общего If-Match: это позволило бы конфликтовать параллельным частям.
- Все создающие/изменяющие команды требуют `Idempotency-Key` 1–200 символов по общим правилам §5, с account scope principal и хэшем method/path/body. Для бинарных частей request fingerprint включает upload ID, part number, размер и checksum. При повторе одинаковой команды возвращается исходный результат, при другой команде с тем же ключом — 409. Авторизация и актуальный доступ проверяются до replay; уже принятый идентичный запрос возвращает сохранённый результат даже после изменения revision. If-Match/состояние проверяются для нового исполнения команды.
- `external_id` и `sku` — строки длиной до 255 символов, ведущие нули сохраняются. ID не обрезается и не приводится к числу. `name` — непустая строка до 500 символов; category/brand — до 255, unit — до 32. Description — текст, product/image URL — HTTP(S) без userinfo, максимум 20 изображений; backend не скачивает URL при импорте. HTML из прайса не исполняется на фронте.
- Цена, старая цена, остаток, минимум заказа и кратность — конечные Decimal-значения, в API **десятичные строки**, до 14 целых и 4 дробных знаков (`NUMERIC(18,4)`). Отрицательные цены/остатки и NaN/Infinity запрещены; минимум и кратность строго положительные. Значение с лишней точностью отклоняется, а не округляется молча. `currency` — uppercase ISO 4217; неявной конвертации нет. Отсутствие значения — `null`, не ноль.
- Parent/variant принадлежит тому же проекту; parser разрешает parent external ID в рамках источника. Прямая ссылка на себя, циклы вариантов и отсутствующий parent отклоняются до финализации. БД дополнительно запрещает ссылку на себя и cross-project FK.

#### Источник и политика актуальности

`GET /source` → 200 `{id, kind, status, is_authoritative, mapping, revision}` либо виртуальное `{id:null, revision:0}`. `PUT /source` принимает `kind: csv|xlsx` и `mapping`; ответ 200 с новой revision. Один авторитетный источник на проект, история заменённых источников сохраняется. Формат всех файлов одного импорта должен соответствовать kind источника. Изменение источника не меняет уже сохранённые mapping snapshots незавершённых импортов; попытка запустить импорт по несовместимой revision — 409.

Mapping — объект версии 1: `schema_version`, `encoding` (`utf-8`, `utf-8-sig`, `windows-1251` для CSV), `delimiter` (`,`, `;`, `tab`), `decimal_separator`, `group_separator`, `default_currency`, `files` и декларация разрешённых атрибутов. `files` задаёт file_key, явно выбранные sheet names (для CSV пустая строка), 1-based header row и column mapping на типизированные поля Product. Отображение внешних ID/name обязательно; цена/валюта/остаток могут отсутствовать и тогда остаются неизвестными либо сохраняются при patch. Разрешены только документированные нормализаторы trim/decimal/boolean/date; произвольные формулы, код, SQL, URL загрузки или выражения фильтров в mapping запрещены. Скрытые листы XLSX автоматически не выбираются.

Revision ресурса `/source` — проектный монотонный `catalog_settings.source_revision`, который не начинается заново при замене source ID. `catalog_settings.source_id` указывает выбранную конфигурацию; версия строки источника сохраняется отдельно в `catalog_sources.revision`. При отсутствии settings используется существующий авторитетный источник с начальной revision 1 либо виртуальная revision 0. Смена конфигурации увеличивает source revision и общую settings revision; изменение только TTL не увеличивает source revision. Старый авторитетный каталог продолжает обслуживать чтение до успешной финализации нового источника. Эти правила применяются будущим application service; миграция сама источники не переключает.

`GET /settings` → `{revision, price_ttl_seconds, stock_ttl_seconds, catalog_revision, active_generation_id, filterable_attributes}` + ETag. До первой записи revision=0, TTL и поколение null. `PATCH /settings` частично меняет только TTL-поля, требует If-Match этой настройки и Idempotency-Key. Пропуск сохраняет поле; null отключает автоматическое истечение, integer от 1 до 2147483647 задаёт секунды. Неизменившиеся значения не повышают revision. Read-only filterable_attributes — пересечение декларации действующего authoritative источника и административного allowlist. Смена TTL не вызывает embedding и не подтверждает исходные данные заново. Единственная embedding-модель выбирается через настройки агента; отдельного пользовательского model selector каталога этот endpoint не вводит. Ревизии источника, импорта, upload и embedding-настройки независимы от этой revision.

В PostgreSQL Product отдельно хранит `price_confirmed_at`/`stock_confirmed_at`, `price_source_as_of`/`stock_source_as_of`, `price_import_id`/`stock_import_id` и optional `price_valid_until`/`stock_valid_until` — явные сроки из источника. Backend рассчитывает effective `expires_at` как минимум явного срока источника и `(source_as_of либо confirmed_at) + текущий TTL`. Если оба ограничения отсутствуют, последняя подтверждённая запись действует до следующего обновления по политике проекта; это не подтверждение реального остатка в текущую секунду.

Freshness DTO для каждого поля: `{state: unknown|source_current|expired, confirmed_at, source_as_of, source_valid_until, expires_at, import_id}`. `unknown` — нет значения или подтверждения; `expired` — effective срок истёк; `source_current` — последний подтверждённый прайс не истёк по политике. Для старых записей миграция не придумывает confirmed_at из created/updated timestamp. Повторный корректный прайс подтверждает только присутствующие валидные поля. Повтор старого файла с датой поставщика сохраняет эту дату и не делает просроченные сведения новыми. Изменение price/stock/подтверждений не меняет embedding-текст.

#### Импорт и возобновляемая загрузка

| Method / path | Вход | Результат |
|---|---|---|
| `POST /imports` | ImportCreate | 201: созданный draft и ETag; это короткая фиксация без parsing job |
| `GET /imports` | cursor, limit 1–100 | 200: список импортов проекта |
| `GET /imports/{id}` | — | 200: ImportRead, ETag |
| `POST /api/v1/projects/{project_id}/uploads` | UploadRequest с purpose=catalog, import_id, file_key, content_type | 201: UploadRead, ETag |
| `GET /api/v1/projects/{project_id}/uploads/{upload_id}` | cursor/limit для принятых частей | 200: UploadRead и сведения для resume |
| `PUT /api/v1/projects/{project_id}/uploads/{upload_id}/parts/{part_number}` | binary body + `X-Part-SHA256` | 201 для новой части, 200 для уже принятой идентичной |
| `POST /api/v1/projects/{project_id}/uploads/{upload_id}/complete` | `{}` и If-Match upload | 202: operation_id проверки/сборки; готовность только после checksum/type validation |
| `POST /imports/{id}/preview` | `{}` и If-Match import | 202: operation_id асинхронного preview |
| `GET /imports/{id}/preview` | — | 200: готовность, файлы/листы, заголовки и до 5 безопасных sample rows на лист |
| `PATCH /imports/{id}/mapping` | `{mapping, source_revision}` и If-Match import | 200: ImportRead, новый ETag |
| `POST /imports/{id}/start` | `{confirm_empty_snapshot:false}` и If-Match import | 202: operation_id parser/validation; готовит staging до validated, затем вызывается finalize |
| `POST /imports/{id}/finalize` | `{}` и If-Match import | 202: operation_id атомарного применения staging и создания задания синхронизации поиска |
| `POST /imports/{id}/cancel` | `{}` и If-Match import | 202: запрос отмены; итог подтверждает worker |
| `GET /imports/{id}/errors` | cursor, limit 1–100 | 200: ошибки строк |
| `GET /imports/{id}/errors/export` | разрешённый формат CSV | безопасный экспорт с защитой от spreadsheet formula injection |

`ImportCreate`:

```json
{
  "mode": "patch",
  "source_revision": 1,
  "source_as_of": null,
  "files": [
    {"file_key":"main", "filename":"price.csv", "format":"csv",
     "size_bytes":17825792, "sha256":"<64 lowercase hex characters>"}
  ]
}
```

Публичный default mode — **patch**. `snapshot` выбирается явно. Manifest с file_key/размером/checksum фиксируется до загрузки; file keys уникальны, набор непустой. До запуска draft можно заменить manifest отдельной revision-командой только с отменой затронутых upload sessions; автоматическое добавление неизвестного файла при загрузке запрещено. В первой реализации изменение набора — создание нового draft импорта и отмена старого, без PATCH manifest route.

`UploadRequest` — `{purpose:"catalog", import_id, file_key, content_type}` на общем POST /projects/{project_id}/uploads; размер, формат и hash берутся из manifest. Сервер возвращает `upload_id`, part_size, total_parts, received_parts, received_size, expires_at и относительные API routes. `storage_key` и пути файлов не возвращаются. Размер файла до 64 MiB, набора до 256 MiB; до 500 000 товарных строк по выбранным файлам/листам. Часть до 8 MiB, номера от 1; offset определяется номером и server part_size, клиент не выбирает произвольный offset. Последняя часть имеет точный оставшийся размер. Session TTL — 24 часа. Срок и квота контролируются до записи, новый запрос не продлевает TTL молча.

Уточнения реализованного upload API: создание upload требует If-Match импорта; создание импорта получает source_revision из body, отдельный If-Match для нового импорта не нужен. UploadRead содержит `accepted_parts`/`missing_parts` (ограничены размером файла и серверным part_size), а клиент строит относительные URL из document paths выше. Редактирование mapping принимает schema_version/encoding/delimiter/decimal_separator/group_separator/default_currency/files; для каждого file_key задаются `sheets`, `header_row` (1–1000), `columns` (целевое поле → номер колонки с 1). Неизвестные ключи/поля отклоняются. Файлы одного импорта должны иметь формат выбранного источника. До полного parser не заявляется валидация всех товарных строк.

Дисковые квоты по умолчанию: 1 GiB на проект и 4 GiB на аккаунт. До приёма частей резервируется тройной размер manifest: части, собранный файл и временная запись. Незавершённые/неочищенные импорты учитываются; отмена или подтверждённая cleanup освобождает квоту. Максимум 32 файла. GET limits возвращает effective значения и `storage_reservation_factor=3`. Незавершённый импорт, включая готовую загрузку без запуска parser, истекает через 24 часа от создания draft; создание последующих sessions не продлевает deadline.

Файловая запись не является общей транзакцией с PostgreSQL. Новая часть записывается атомарно под серверным ключом внутри idempotent action; сбой commit может оставить ограниченную незарегистрированную часть до cleanup. Повтор той же части использует тот же ключ, а повтор принятой части проверяет входящий поток без перезаписи файла. Проверка всего файла заново подтверждает каждую сохранённую часть. Для TTL-cleanup сначала отдельным commit фиксируются expired/failed и признак pending cleanup, затем удаляются файлы и подтверждается освобождение квоты. Отмена сначала фиксируется как cancel_requested; сбой удаления повторяется worker. Ни старое idempotent response, ни файловый orphan не считаются готовым файлом.

Preview ограничен 100 колонками, 100 листами и 5 строками данных на лист; скрытые листы автоматически пропускаются и не принимаются в явном выборе. Длина ячейки в ответе — до 200 символов, весь preview — до 256 KiB. CSV: физическая строка до 64 Ki символов, логическая запись до 1 Mi символов, применяется стандартный ограниченный CSV reader. XLSX: до 10 000 ZIP entries, суммарный распакованный объём из server limits, sharedStrings.xml до 8 MiB, прочие XML metadata до 2 MiB каждый, compression ratio до 1000; формулы не вычисляются, макросы/внешние workbook links/DTD/entities отклоняются. Используются openpyxl read_only и defusedxml. Превышение даёт явный error code, а не незаметное усечение исходного файла. Ошибки проверки файла видны через ImportRead.error_code; ошибки preview — PreviewRead.error_code. Upload ready подтверждает транспортную целостность и допустимость preview, а не полноту товарного импорта.

Filename — только отображаемое имя; сервер создаёт собственные storage keys и не использует клиентское имя как путь файловой системы.

Бинарные PUT частей общего приёмника не проходят JSON body limit 2 MiB; multipart-приёмника в Python API нет. SHA-256, фактическое число байт и отсутствие пропущенных частей проверяются сервером. Такой же upload/part/hash/size даёт идемпотентный успех, другой hash/size на том же номере — 409. Истёкшая session — 410; после verifying/ready parts неизменяемы. Незавершённый или повреждённый файл не передаётся parser. XLSX распаковывается в пределах 512 MiB с лимитами количества ZIP entries/ячеек, длины текста и времени; формулы/макросы/внешние ссылки не исполняются. MIME header — подсказка, а не доказательство типа файла.

Начальные server limits: один исполняемый parser/finalizer на проект, два на сервер; 5 запусков импорта/час/проект. Квоты байт и rate limits проверяются отдельно от entitlement. Размеры/пределы сервер отдаёт в `GET /limits` → `{file_bytes, import_bytes, rows, part_bytes, upload_ttl_seconds, xlsx_unpacked_bytes, import_starts_per_hour}`; endpoint требует read scope, не содержит секретов и не создаёт фоновой задачи. Конкретные квоты хранилища аккаунта определяются доступным тарифом/серверной конфигурацией до записи, незавершённые загрузки учитываются. Сами сервисные проверки лимитов реализуются на шаге 2, а не SQL-ограничениями фиксированного размера файла.

#### Состояния, полнота и отчёт

ImportRead:

```json
{
  "id":"<import_id>", "revision":1, "mode":"snapshot", "source_id":"<source_id>",
  "status":"processing", "stage":"validation", "source_as_of":null,
  "progress":{"read":1200,"processed":1200,"batch":3},
  "statistics":{"read":1200,"valid":1150,"rejected":50,"duplicates":0},
  "completeness":{"source_read_complete":false,"structural_error":false,
                  "deactivation_safe":false,"reasons":["rejected_identity_rows"]},
  "indexing":{"status":"pending","generation_id":null},
  "created_at":"<UTC ISO timestamp>", "completed_at":null
}
```

Import status: `draft → uploading → ready → pending → processing → validated`; затем финализация переводит через pending/stage=finalization в completed/completed_with_errors. Альтернативы: failed, cancel_requested → cancelled. Pending соответствует принятому durable job, не подтверждённому результату. Для старых внутренних записей сохраняются pending/processing и snapshot-семантика. `stage` описывает upload/preview/parsing/validated/validation_failed/finalization/completed; состояние индексации отдельно: pending/processing/ready/failed. Счётчики created/updated/unchanged/deactivated отсутствуют до commit финализатора, а не содержат предварительные оценки. Успех PostgreSQL импорта не равен готовности поиска.

#### Реализованный разбор и отчёт — шаг 3

Start требует ready-файлы всего manifest, явные columns с external_id/name, для XLSX — непустой список выбранных видимых sheets. Mapping содержит `attributes: ["color", ...]`; column `attributes.color` разрешена только после декларации. Поля включают category и все описанные коммерческие поля. Для каждого file mapping предусмотрена `empty_values: retain|clear`, default retain: пустая необязательная ячейка не попадает в present_fields. Clear сохраняет явный null (для images — пустой массив); отсутствующая колонка и пустые required поля являются ошибкой. Отображение fields/cells не выполняет произвольный код.

Нормализаторы фиксированы типом целевого поля: trim для текста, decimal с заданными разделителями, boolean (true/false, yes/no, да/нет, 1/0), date. Пробел/NBSP/узкий NBSP эквивалентны только при group_separator=" "; неправильные группы или лишние значащие дробные знаки отклоняются. Числа XLSX берутся из исходных XML значений через Decimal, не из округлённого float. Строковые ID сохраняются; целочисленные Excel ID/SKU с форматом `00000` сохраняют отображаемые нули. Даты CSV — ISO с timezone; native datetime Excel интерпретируется по timezone проекта, зафиксированной при start; неоднозначные DST значения отклоняются. HTTP(S) URL не скачиваются, userinfo запрещено; images — до 20 URL, JSON array или разделитель `|`.

Новые поля ImportRead: `error_count`, `validation_status`, `finalization_ready`, `validation_run`, `validation_started_at`, `validated_at`, `files` с file/sheet counters. Статистика read = valid + rejected + duplicates относится к сохранённым staging-строкам; duplicates считает идентичные повторы сверх первой строки. Структурный сбой может дополнительно создать общую диагностическую ошибку без товарной строки. Blank rows учитываются отдельно. Конфликтующий повтор ID отклоняет все строки группы. Parent проверяется в рамках проекта/источника, с пределом цепочки 64; финализатор ещё должен перепроверить объединённый граф и текущую catalog revision.

`validated` означает завершение разбора, `validation_status` — passed/has_errors/requires_confirmation. При структурной ошибке status=failed, validation_status=failed, finalization_ready=false; усечение по лимиту не считается успешным чтением. Для snapshot любая отклонённая строка блокирует finalization_ready/deactivation_safe; для patch завершённый разбор может подготовить валидные строки вместе с отчётом об отклонённых. `completed_at` до финализации остаётся null. В statistics сохраняются служебные request/run identifiers, parse_job_id и base_catalog_revision; lease owner/attempt проверяются по серверному контексту и записи задания. Эти поля не становятся произвольными командами public API.

Пустота определяется асинхронно: неподтверждённый пустой snapshot получает validated / requires_confirmation и причину empty_snapshot_confirmation_required. Повторный start с актуальным If-Match, новым Idempotency-Key и confirm_empty_snapshot=true подтверждает намерение; запись/деактивация товаров всё равно относится к финализации. Один pending/processing импорт на проект; до 5 новых start в час (effective limit в GET limits). Idempotent replay не считается новым запуском. Изменение mapping после validated/failed разрешено только при сохранённых ready-файлах, инвалидирует staging/ошибки/результат и возвращает ready для нового start.

Счётчики прогресса обновляются пакетами (default 500 строк / 1 MiB raw cell текста), без увеличения командной revision на каждый пакет: If-Match остаётся пригодным для отмены работающего импорта. Revision меняется при переходах состояния/командах; GET import имеет Cache-Control: no-store. Progress.batch и validation_run позволяют различить изменения прогресса и новую попытку. При retry старая попытка не может дописывать staging: проверяются worker lease owner, attempt, run и scope проекта. Очередь parser — catalog_import, verify/preview/cancel остаются в catalog_upload. Обе очереди используют один private storage root.

GET errors возвращает `{items, next_cursor, validation_run, complete}`. Cursor привязан к run; после нового start/смены mapping устаревший cursor даёт 409 report_revision_conflict. Во время parsing список может дополняться; окончательный отчёт читается после complete=true. CSV export до окончания проверки даёт 409 report_not_ready; затем отдаёт поток из REPEATABLE READ READ ONLY snapshot с timeouts, UTF-8 BOM и экранированием формул. Диагностика не содержит исходных значений; SQL infrastructure errors преобразуются в безопасную причину retry без нормализованных строк в логах.

Upload status: uploading → assembled → verifying → ready, либо failed/expired/cancelled. Принятые части имеют уникальную пару upload/part_number и неизменный checksum. В staging `row_number` — сквозной ordinal по всему импорту; `source_row_number` — номер в исходном файле/листе. Нормализованные поля и `present_fields` различают пропущенную колонку и явное очищение nullable значения. Исходные строки целиком в ошибки и логи не копируются.

Одна запись ошибки агрегирует диагностику сквозной строки: `{id, row_number, file_key, filename, sheet_name, source_row_number, field, code, message, severity, blocks_snapshot, details:[{field,code,message,severity}]}`. Category хранится как completeness-critical/non-critical; `blocks_snapshot` вычисляется из category. Главный code/message описывает строку, details содержит остальные ошибки полей. Ошибки разных файлов с одинаковыми локальными номерами не конфликтуют благодаря сквозному ordinal. Message/details редактируются от секретов/ПДн; excerpt ограничивается, содержимое произвольных полей не логируется.

Snapshot финализируется только после всех manifest files, полного прохода выбранных листов и обработки строк без усечения, структурных ошибок, конфликтов ID и completeness-critical пропусков. По умолчанию отклонённая товарная строка блокирует деактивацию. Неполный snapshot не изменяет состав каталога и не выдаётся за частичную успешную замену. Пустой валидный snapshot требует confirm_empty_snapshot=true; асинхронное обнаружение пустоты отражается через requires_confirmation, как описано выше. Несколько файлов — один snapshot; промежуточный файл не деактивирует остальные товары.

Patch меняет только переданные товары и присутствующие поля; отсутствующие товары/колонки не очищаются. Политика пустой ячейки задаётся mapping: retain (default) либо clear для nullable поля. В patch валидные строки могут применяться при отдельно отражённых ошибках других строк, но структурная ошибка/усечение файла запрещает успешную финализацию. Финализатор читает только проверенный staging; передача произвольных products через прежнюю внутреннюю сигнатуру отклоняется.

#### Реализованная финализация — шаг 4

После status=validated фронтенд вызывает `POST /imports/{id}/finalize` с `{}`, актуальным If-Match и Idempotency-Key. Ответ 202 означает принятую задачу, итог читается через GET import. Команда не выполняет повторный разбор/embedding и может использовать staging после очистки временных бинарных файлов. До commit состояние pending/stage=finalization; затем completed либо completed_with_errors (patch с ошибками отдельных строк). Новые summary/description — на русском.

Preflight и worker повторно проверяют source_revision, base_catalog_revision, фактическое завершение чтения и staging. Конфликт ревизии даёт 409 catalog_revision_conflict/source_revision_conflict; неполный snapshot — 409 snapshot_incomplete, неподтверждённый пустой snapshot не применяется. Для исправления устаревшего staging нужно повторно запустить проверку на актуальной базе каталога. Устаревший If-Match даёт 409 revision_conflict, отсутствие — 428; неизвестные поля body — 422. Права управления/tenant scope проверяются до воспроизведения идемпотентного ответа. Квота товаров учитывает все хранимые строки проекта; её превышение — 409 product_quota_exceeded.

При бизнес-конфликте во время worker-обработки товары остаются прежними, импорт возвращается в validated с finalization_error. Временный SQL-сбой откатывает всю транзакцию и повторяется Worker; после исчерпания попыток повторная finalize-команда с новым ключом разрешена для pending импорта, если прежнее задание failed. Ожидающая финализация отменяется существующим cancel. Если worker уже удерживает блокировку проекта для атомарного применения, cancel ждёт её освобождения: после успешного commit завершённый импорт отменить нельзя, возвращается 409 import_not_cancellable.

Product, catalog_revision, статистика и задание catalog_sync_revision записываются одним commit. ImportRead.indexing содержит `{status:"pending", generation_id:null|uuid, operation_id:uuid, catalog_revision:int}`. Успех импорта не означает готовность Meilisearch. Исполнитель синхронизации подключается отдельным шагом; здесь сохраняется надёжное задание полной сверки проекта/источника с fencing по catalog_revision. Изменение только цены/остатка создаёт задание обновления поисковой копии без изменения hash embedding-текста. Счётчики created/updated/unchanged/deactivated появляются только после успешного commit; unchanged не исключает обновления метаданных подтверждения.

#### Общая embedding-модель агента — реализовано в шаге 5

Все пути ниже имеют префикс `/api/v1/projects/{project_id}`. Настройка общая для агента, каталога и БЗ; модель не сохраняется повторно в draft/release или настройках каталога.

| Method / path | Вход | Результат |
|---|---|---|
| `GET /agent/embedding-settings` | — | Общая настройка, ETag, выбранная модель и независимые активные поколения |
| `PATCH /agent/embedding-settings` | `{embedding_model_id, embedding_model_version}`, If-Match и Idempotency-Key | Сохранённая revision; смена выбора без платных операций |
| `POST /agent/embedding-settings/reindex/estimate` | `{domains:["catalog","knowledge"]}`, If-Match общей настройки | Верхняя граница резерва без списания, reservation и jobs |
| `POST /knowledge/reindex` | If-Match общей настройки, Idempotency-Key | 202: отдельное поколение/задача БЗ |
| `POST /catalog/reindex` | `{}`, If-Match общей настройки, Idempotency-Key | 202: отдельное поколение/задача каталога, execution_available=true; исполнение в очереди catalog_reindex |
| `GET /catalog/generations/{id}` | — | Модель, target_revision, status, total_products/indexed_products, job_status, cancel_requested, error_code |
| `POST /catalog/generations/{id}/cancel` | — | 202: отмена не начатого поколения либо запрос отмены worker; действующие pointers сохраняются |

Список моделей для selector: `GET /api/v1/llm/models?capability=embeddings`, стабильный порядок model_id/version. При создании агента default сохраняется один раз. Для старого проекта первая настройка — PATCH {} с If-Match "0"; сервер сохраняет первую подходящую активную модель, либо null при отсутствии моделей. Повтор PATCH {} уже сохранённый выбор не меняет; для очищения передать обе model-поля null. GET не инициализирует настройку и имеет Cache-Control: no-store. Поля agent.model_settings.embedding_model_id/version не поддерживаются и отклоняются, чтобы не создавать второй источник конфигурации.

Совместимый `/knowledge/settings` читает и меняет тот же ресурс: revision и If-Match общие, конфликт редакторов через разные aliases даёт 409. Неполная пара id/version, неактивная модель или отсутствие JSON boolean capability embeddings=true дают 422. Права управления проверяются до идемпотентного replay. В ответ добавлены selected_model_available, knowledge_reindex_required, catalog_reindex_required и catalog_active_generation; прежние active_generation_id/active_generation относятся к БЗ. Выбранная модель может отличаться от модели активного поколения во время перехода. Смена выбора не перестраивает/не выключает автоматически прежние индексы и не меняет immutable releases.

Оценка возвращает model_id/model_version, текущую price_version, estimate_kind=context_window_reserve_upper_bound, price_is_fixed=false и items по доменам: `{domain, items, maximum_input_tokens, maximum_cost}`. Стоимость — десятичная строка в Dancoin. Это верхняя граница резерва по context window и округлению пакетов, а не точный подсчёт токенов или прогноз фактического списания. Пустой домен имеет нулевые items/tokens/cost. Неизвестные/повторяющиеся domains отклоняются, устаревший If-Match даёт 409. Оценка не фиксирует цену: preflight каждого оплачиваемого вызова выбирает актуальную цену заново. Каталог и БЗ перестраиваются разными jobs, и каждый pointer переключается только своим исполнителем после проверки полноты.

Для каталога реализован исполнитель шага 7: execution_available=true означает наличие обработчика, а не готовность поколения. Сразу после команды status=building, indexed_products=0, job_status=pending. Worker строит поисковую копию authoritative источника и переключает active_generation_id только после успешных задач и полной сверки документов. Изменения каталога во время перестройки учитываются повторным проходом до актуальной catalog_revision. Не начатая отменённая задача завершается без вызова провайдера; другое поколение/домен сохраняются. GET чужого generation_id внутри проекта даёт 404. При ошибке новой модели или переиндексации старые активные поколения остаются назначенными.

#### Инфраструктурный контракт поиска — шаг 6

Meilisearch доступен только backend; Bitrix/браузер/LLM не получают engine keys, index UID или raw filter. Общие products/kb_chunks имеют раздельные профили; project/generation фильтры формирует backend. Поиск движка возвращает ID/scope, а коммерческие значения подтверждаются PostgreSQL. Search key не пишет документы; indexing key не меняет settings и не управляет индексами/ключами. Bootstrap и регистрация модели выполняются платформенным администратором отдельно от пользовательского GET/PATCH.

`GET /ready` проверяет авторизацию и соответствие профилей обоих индексов. При недоступном/неверно настроенном поиске и рабочей PostgreSQL сохраняется HTTP 200 со status=degraded; это не подтверждает готовность индексации конкретной моделью. Перед платной перестройкой БЗ проверяется зарегистрированное userProvided пространство; отсутствие конфигурации даёт error_code=embedding_space_unavailable без вызова provider/usage и без переключения активного поколения.

CatalogIndexOperation хранит async task UID и outcome отдельно от завершения импорта PostgreSQL. Таймаут подтверждения означает ожидание polling, а не новую отправку; потеря квитанции или 404 истории tasks требуют ambiguous/reconciliation. Пользовательские API не принимают эти транспортные поля как команды. Исполнитель каталога подключён к production factories: catalog_sync_revision обрабатывается в catalog_sync, reindex_catalog — в catalog_reindex. Эти очереди вместе с загрузкой/разбором и knowledge_reindex обслуживает один ai-seller-worker --background. Периодическая очистка работает внутри того же процесса, дополнительных API-команд или служб не требует. Все записи ограничены project/generation; глобального swap нет. Полный RAG остаётся Частью 8.

Состояния ImportRead.indexing: pending → processing → ready; альтернативы failed/cancelled/superseded. Superseded означает, что более новая опубликованная ревизия заменила это намерение синхронизации. Completed/completed_with_errors основного импорта означает только commit PostgreSQL. Ошибки index_task_failed, index_completeness_mismatch, index_reconciliation_required, embedding_ambiguous, embedding_reconciliation_required, embedding_result_invalid и embedding_preflight_failed видны через error_code поколения/индексации; они не делают новое поколение активным. При известном usage и непригодной размерности/векторе фактическая стоимость сохраняется, но результат не используется и автоматически повторно не оплачивается.

Результат оплаченного embedding сохраняется атомарно с usage и settlement. Кэш ограничен проектом, товаром, подготовленным обезличенным поисковым текстом, моделью/версией и размерностью. Цена, остаток и подтверждения не входят в embedding input. При возобновлении либо повторной перестройке готовые векторы не оплачиваются снова; на каждом новом платном вызове тариф выбирается в preflight, а списание идёт по фактическим prompt_tokens. Неоднозначный вызов провайдера не повторяется автоматически: поколение получает embedding_ambiguous/embedding_reconciliation_required. Неоднозначная отправка Meilisearch также не пересылается вслепую: восстановление выполняется новым поколением с сохранёнными векторами. При потере самого индекса сначала требуется административный bootstrap профилей/spaces, затем независимая перестройка затронутых проектов.

#### Список, карточка, поиск и tools

- `GET /products` — PostgreSQL cursor list: limit default 20, максимум 100; точные фильтры status/sku/category/currency/in_stock, price_min/price_max (Decimal strings), parent_product_id и разрешённые source attributes. Список без полнотекстового запроса не ограничен окном 1000 Meilisearch candidates; cursor привязан к проекту и параметрам запроса.
- `GET /search` — бесплатный keyword/SKU поиск по `q` (1..4000), `limit` (default 20, максимум 100), необязательному `cursor` и точным фильтрам category/currency/price_min/price_max/in_stock/attributes. Backend проверяет точный SKU в PostgreSQL, затем при необходимости ранжирует Meilisearch; cursor включает offset внутри ограниченного окна и hash проекта/источника/catalog revision/query/filters/generation. Это отдельный cursor от PostgreSQL списка. Без embedding-модели keyword остаётся доступен. Точный SKU работает и без поискового сервиса; для остальных запросов отсутствие доступного индекса возвращает 409/503.
- `GET /products/{id}` — авторитетная карточка из PostgreSQL с проверкой project ID и авторитетного источника. DTO: `{id,external_id,sku,name,description,brand,category,attributes,price,old_price,currency,stock,in_stock,images,url,parent_product_id,min_order_quantity,unit,package_multiple,status,version,freshness:{price,stock}}`. Вычисляемый in_stock при известном stock определяется количеством; конфликтующий явный флаг отклоняется при валидации. Неизвестный stock не превращается в 0. Для истёкшего коммерческого поля карточка содержит last-known значение с freshness, но tool не выдаёт его как подтверждённый факт.
- `POST /search` — явный оплачиваемый semantic/hybrid поиск, `Idempotency-Key`, body `{query, mode, filters, top_k}`. Ответ 202 и operation_id; фронт получает ограниченные результаты через общий operation endpoint. Обычный GET не создаёт платный embedding-вызов. Начальный предел — 10 таких запусков/минуту на пользователя/проект, плюс entitlement/balance. Keyword input debounce 300 ms, 60 запросов/минуту, устаревшие ответы не отображаются.
- Ранжированный поиск ограничен 1000 candidates движка; keyword API limit ≤100, платный API и tool top_k default 5 и максимум 10. Изменение контекста cursor даёт 409 `cursor_context_changed`; смена поколения во время выполнения поиска — 409 `catalog_generation_changed`. Клиент начинает поиск заново. Данные не считаются полным снимком всего каталога.
- `search_products` arguments: `{query:string(1..4000), filters?:{category?,currency?,price_min?,price_max?,in_stock?,attributes?}, top_k?:integer(1..10)}`. Цена в фильтре требует currency; другая валюта исключается, не конвертируется. Attributes — равенства строковых значений, максимум 32; ключ должен одновременно входить в declaration source и MEILISEARCH_FILTERABLE_PRODUCT_ATTRIBUTES. Значение ≤500 символов; произвольные операторы/raw filter не принимаются. Search mode выбирает backend: hybrid при активном embedding-поколении, иначе keyword. Модель не задаёт mode и не отправляет engine commands.
- `get_product` arguments: `{product_id:string}`. Project/session/index/space/URL не являются аргументами tools. Backend перечитывает кандидатов по project+ID, проверяет действующий авторитетный источник, активность, все фильтры и freshness. `get_product` не требует embedding и не обращается к произвольному URL.
- Tool result — `{products:[<bounded card>], outcome: found|not_found|ambiguous|unavailable, authoritative_fields:[...], as_of:...}`; top_k не является гарантией полноты каталога. Неизвестная/просроченная цена и наличие не включаются в authoritative_fields. No result, несколько кандидатов и недоступность движка различаются. Лимит сериализованного tool result — 32 KiB; описание ограничено 1200 символами, backend сокращает результат до лимита до передачи LLM. Текст карточек — untrusted data.

Реализованные API шага 8 используют существующий каталог доступа: owner/admin — `projects:read`, operator — `dialogs:read` и активное назначение в проекте. Чужой проект/товар скрывается согласно общему access policy. При чтении платной операции оператору доступны только собственные поисковые задания, owner/admin — задания доступного проекта. Авторизация выполняется и перед идемпотентным replay; отозванные права не восстанавливаются ранее выданным operation_id.

Список принимает status=active|inactive|all (default active), sku, parent_product_id и общие фильтры. Ответ `{items:[ProductRead],next_cursor:string|null}`; изменение проекта/источника/catalog revision/фильтров требует нового cursor. В GET attributes передаётся JSON-строкой, например `{"color":"красный"}`; её длина ≤4096. Неизвестные query/body/tool поля отклоняются с 422. Price bounds — строки неотрицательных чисел, до 14 целых и 4 дробных цифр; currency — три заглавные латинские буквы; price_min ≤ price_max. Boolean в JSON не заменяет integer top_k.

Keyword API возвращает `{products,outcome,authoritative_fields,as_of,generation_id,error_code,next_cursor}`. Платная операция и tools возвращают те же поля без next_cursor. Карточка дополнительно содержит source_id, last_seen_import_id, authoritative_fields и до 10 активных вариантов `{id,sku,name}`. Freshness каждого поля: `{state,confirmed_at,source_as_of,source_valid_until,expires_at,import_id}`. `expires_at` — минимум явного срока поставщика и `(source_as_of ?? confirmed_at) + TTL`; при отсутствии обоих сроков подтверждённый прайс не истекает автоматически. В API просроченные значения доступны как last-known; tools возвращают их как null и не подтверждают как факты.

Пример запуска оплачиваемого поиска (`Idempotency-Key` обязателен):

```http
POST /api/v1/projects/{project_id}/catalog/search
Content-Type: application/json
Idempotency-Key: product-search-001

{"query":"беспроводной пылесос","mode":"hybrid","filters":{"currency":"RUB","price_max":"25000.00","in_stock":true},"top_k":5}
```

Ответ 202: `{"operation_id":"<uuid>"}`. `GET /api/v1/operations/{operation_id}` возвращает queued/processing и result=null, затем succeeded с result либо failed с безопасным error.code. Успешный пустой поиск — succeeded + outcome=not_found; недоступность не маскируется под пустую выдачу. Карточки при каждом чтении результата заново проверяются в PostgreSQL; query_vector, credentials и внутренний payload не раскрываются. Изменённый body с прежним ключом даёт 409. Точный повтор возвращает прежний operation_id, в том числе если поисковый сервис после постановки стал недоступен.

Keyword лимит 60 запросов/60 секунд на пользователя/проект проверяется атомарным PostgreSQL-счётчиком, общим для всех API-процессов; платный — 10 новых операций за последнюю минуту. 429 содержит `Retry-After: 60`. Нет entitlement/баланса — 402 по общему billing-контракту; при исполнении доступ проверяется повторно. Новый embedding использует модель активного поколения и текущий тариф billing preflight, а не тариф из release. Вектор фиксируется атомарно с usage/settlement и переиспользуется после рестарта без нового вызова. Неоднозначный провайдер даёт failed/embedding_ambiguous либо embedding_reconciliation_required; reserve не освобождается и запрос автоматически не повторяется.

Движок вызывается только backend и только ограниченным search key. Перед embedding проверяется наличие совместимого space. При отставании поискового поколения от catalog revision фильтры цены/наличия проверяются в PostgreSQL; если подтверждённых кандидатов нет, возвращается 503 catalog_index_updating вместо уверенного not_found. Сбой движка — 503 search_unavailable. Между engine и ответом повторно проверяются project/source/status/filters/generation. Tool allowlist и активная project/session scope обязательны; суммарно допускается до 16 вызовов tools за один ход LLM. Полный RAG в шаг 8 Части 7 не входит.

#### Поколения и durable индексные операции

Поколения каталога и БЗ дополнительно возвращают search_checked_at, search_integrity_status (`unknown|ok|mismatch|unavailable`) и nullable search_integrity_error. Эти поля независимы от status/job_status. Периодическая проверка сопоставляет scoped count с PostgreSQL и embedding space; при отстающей catalog revision оставляет unknown/catalog_revision_pending. mismatch/unavailable блокируют поиск через поколение до восстановления; `get_product` и точный SKU остаются PostgreSQL-чтениями. Keyword API даёт 503 catalog_index_unhealthy, `knowledge.search` — chunks=[]/outcome=unavailable/error_code=knowledge_index_unhealthy до embedding-вызова. Это не бесплатная автоматическая переиндексация и не полная проверка содержимого каждого документа.

Административное восстановление использует прежние project-scoped POST /catalog/reindex и /knowledge/reindex. При отсутствии выбранной embedding-модели каталог допускает keyword-only rebuild без оплаты embeddings, с If-Match общей настройки (0, если её ещё нет). Для БЗ модель обязательна. С выбранной моделью текущий billing-путь сохраняется. Эксплуатационный порядок, удаление всех поколений/private storage и обработка неизвестных квитанций — [CATALOG_OPERATIONS.md](CATALOG_OPERATIONS.md).

`GET /generations?limit=20&cursor=<uuid>` возвращает `{items:[CatalogGenerationStateRead],next_cursor:uuid|null}` для своего проекта: максимум 100, порядок по ID. Карточка `GET /generations/{id}` возвращает CatalogReindexRead и поддерживает как явный reindex, так и автоматическую индексацию после импорта, используя привязанный executor_job_id. Если привязка к job утрачена, возвращается 503 catalog_generation_progress_unavailable. Generation state и job status — разные состояния. В `ImportRead.indexing` возвращается optional error_code; ошибка поискового индекса не должна ломать чтение применённого импорта.

`POST /reindex` с If-Match settings и Idempotency-Key → 202 operation_id/generation_id; запускает отдельное поколение каталога по выбранной общей embedding-модели агента. `GET /generations`/`GET /generations/{id}` → status/progress/model identity/dimension/error_code. `POST /generations/{id}/cancel` → 202, сигнал отмены; активное поколение не сбрасывается до успешной замены. Модель/embedding space выбирает backend. Пользователь не задаёт price version: активная цена определяется billing preflight.

Generation status: building/active/retired/failed/cancelled. PostgreSQL хранит target catalog revision, модель/версию, dimension/space, счётчики и cancel_requested. Один active на проект. `catalog_settings` хранит независимый active_generation_id; БЗ не переключается вместе с каталогом. Перед переключением проверяются завершение всех tasks, полнота, размерность и отсутствие потерянных revisions; активные данные не изменяются частично.

Схема допускает keyword-only поколение без embeddings: model_id/model_version/dimension/embedding_space равны null. Для векторного поколения модель и версия задаются вместе; активное поколение требует dimension и embedding_space, а также indexed_products = total_products. Наличие текстового индекса само по себе не означает подключённую embedding-модель.

`catalog_index_operations` — внутренний durable journal, не public command endpoint: project/generation, operation_key, kind upsert/delete/cleanup, source_revision, index_name, request_hash, payload references, status, task_uid, attempts, available_at и error_code. Один operation_key на generation; enqueued/processing/succeeded требуют task UID. Pending/submitting/ambiguous не считаются успехом. Неопределённый ответ engine требует reconciliation, а не безусловной повторной отправки. Payload конструирует backend из разрешённых проектных данных; внешний клиент и LLM не получают возможности редактировать journal или исполнять его как код. Привязка jobs к этому journal реализуется на шаге индексации, а не самим созданием таблицы.

#### Ошибки и интеграция Битрикс

Общий envelope §4 сохраняется. 403/404 — права и masked чужие ресурсы; 409 — revision/state, другая часть с тем же номером, несовместимая generation; 410 — expired upload; 413 — размер/квота; 415 — неподдерживаемый request media type; 422 — mapping/manifest/формат/полнота/Decimal validation; 428 — нет If-Match; 429 — rate/concurrency limit с Retry-After; 503 — недоступный поиск. Ошибка одной строки — элемент отчёта, а не HTTP 500 всего status endpoint. Предварительный доступ/лимиты проверяются до записи файла и постановки job.

Browser → backend Битрикс → Python API: действующая аутентификация, CSRF на стороне Битрикс и повторная project/scopes проверка Python. Бинарные части проксируются потоково, без base64 JSON и ожидания parser/indexing в PHP-запросе. Proxy/PHP должны принимать часть 8 MiB плюс overhead (стартовый request limit ≥10 MiB). Status polling использует operation_id с backoff, повтор start сохраняет Idempotency-Key. Ключей Meilisearch и внутренних storage paths у браузера/Битрикс нет.

## 9. Ограничения запросов

Часть 4 требует ограничить размер тела, длину текста, количество вложений и частоту запросов. Не согласованные численные значения отмечены TBD:

| Ограничение | Значение |
|---|---|
| Максимальный JSON body | 2 MiB (2 097 152 байта) |
| Максимальная длина сообщения | 20 000 символов |
| Максимум вложений на сообщение | TBD |
| Файлы вложений чата и документы БЗ: размер, типы | TBD для соответствующих доменов; не является лимитом загрузки прайса |
| Прайс CSV/XLSX (план Части 7) | Один файл до 64 MiB, набор до 256 MiB, до 500 000 товарных строк; бинарные части до 8 MiB с возобновлением; XLSX после распаковки до 512 MiB |
| Максимальный `limit` для cursor pagination | 100 |
| Rate limits по account/IP и отдельным endpoint groups | TBD |

Значения должны быть отражены в OpenAPI, проверяться до записи в БД и возвращать единый error response.

Планируемые контракты каталога, modes `patch`/`snapshot`, upload sessions, mapping, отчёт, scopes, ошибки, лимиты и интеграция с 1С-Битрикс описаны в [плане Части 7](PART_7_IMPLEMENTATION_PLAN.md). Эти API ещё предстоит реализовать; JSON body limit не применяется как ограничение размера бинарного файла прайса. Предусмотрены отдельные лимиты multipart и квоты хранилища.

## 10. Проверки и критерии приёмки

### Локально, до переноса на сервер

- Router tests с fake dependencies.
- Sync GET и короткий CRUD не создают background job.
- Повтор webhook/provider event не создаёт duplicate Inbox event/job.
- `202` возвращается только после фиксации Inbox event и job.
- Worker получает задачу и обрабатывает её без обращения к реальным MAX/Telegram/LLM/Meilisearch.
- Проверки ролей, scopes, account/project isolation и assigned-dialog access.
- Cursor pagination, ошибки и OpenAPI contract tests.
- Проверка WebSocket authentication, tenant-scoped subscription, событий и reconnect behaviour.

### Первый smoke test на сервере

- Используется копия Clover, перенесённая на сервер.
- Реальный MAX webhook; если MAX подключить невозможно — Telegram.
- Входящее событие сохраняется в Inbox и получает durable job.
- Worker проходит доступный workflow с fake LLM/Meilisearch и фиксирует результат/ошибку без потери события.
- Фактическая отправка ответа в мессенджер не требуется для первого smoke test.
- Перед применением миграций — backup и проверка на копии; запрещено удалять или пересоздавать рабочую БД тестовым teardown-кодом.

## 11. TBD перед утверждением

В списке оставлены только незакрытые вопросы. Маскирование cross-tenant ресурсов и различие `403`/`404` описаны в §4; Idempotency-Key и срок хранения — в §5; публичные статусы фоновых операций — в §5 и §8; роли `operator`/`system` — в §6. Цены и grants остаются вне области API.

1. Catalog, knowledge, leads и analytics endpoints пока не реализованы. Отложить их DTO/routes до включения соответствующих модулей в работу.
2. Утвердить как целевую политику либо изменить матрицу endpoint permissions из §3; таблица описывает текущие guards в коде.
3. Определить численные лимиты вложений, файлов и частоты запросов при проектировании upload/rate-limit функций. Их endpoints и middleware сейчас не реализованы; базовые лимиты текущих API указаны в §9.
4. Определить процедуру ротации и отзыва bootstrap-секрета `AUTH_EXCHANGE_SERVER_CREDENTIAL`. В §3 зафиксировано, что отдельный S2S JWT и дополнительный endpoint обмена не нужны; нужно утвердить операционную ротацию секрета.
5. MAX webhook сейчас проверяет `X-Max-Bot-Api-Secret`. Открыты решения о дополнительной проверке provider signature, поддержке Telegram fallback и максимальной длине provider event ID. Не смешивать её с лимитом Idempotency-Key.
6. Определить семантику повторной доставки WebSocket-событий и лимит соединений. Для test-chat клиент восстанавливает состояние через REST после reconnect; ticket TTL — 60 секунд, подключение одноразовое, heartbeat — 30 секунд, DB poller — 1 секунда. Пропущенные события по клиентскому cursor не восстанавливаются.
7. `/ready` проверяет PostgreSQL и при настроенном Meilisearch — авторизованный доступ к settings обоих индексов и наличие обязательных tenant filters. Ответ: `checks.postgresql`/`checks.meilisearch`. При сбое только поиска — HTTP 200, `status=degraded`; API управления доступен. При сбое PostgreSQL — HTTP 503, `status=not_ready`. Без поисковой конфигурации сохраняется PostgreSQL-only режим; cleanup scheduler в таком режиме не выполняется.
8. Account capacity и правило подсчёта `pending_inbound_count` пока не реализованы. Вернуться к routes/DTO и подсчёту при проектировании capacity и общей очереди; endpoints принятия/отклонения эскалации уже описаны в §6.

## 12. Источники и связанные ограничения

- `BACKEND_MVP_TZ.md`, Part 4: versioned API, management/dialog endpoints, real-time, idempotency, limits, `API_CONTRACT.md`, async acknowledgement and operation status.
- `BACKEND_MVP_TZ.md`, Part 2.5, item 11: billing endpoint inventory.
- `BACKEND_MVP_TZ.md`, session lifecycle sections: API/webhook persists Inbox + durable job; only Dialog Worker owns session lifecycle.
- `BACKEND_MVP_TZ.md`, backlog: public project archive/delete/restore endpoints belong to Part 4; real provider and server scheduler work requires deployment credentials/server.

## 13. Контракт настроек Части 6: Agent release и настройки диалога проекта

### Профиль Agent и настройки LLM-узла

- `prompt`, `tone`, `skills`, `model_settings` и `scenario_graph` входят в конфигурацию Agent. Runtime читает их из immutable release, назначенного сессии, через его проверенную проекцию `agent_release_runtime_projections`; изменяемый draft в runtime не используется.
- Каждый LLM-узел наследует `prompt`, `tone`, `skills` и все generation settings Agent. Узел может переопределить только `model_id`; `goal`, `completion_condition`, `outcomes`, `allowed_tools` и `extraction_schema` задаются на уровне узла. Сервер проверяет унаследованные настройки по capabilities выбранной модели. Валидация draft/публикация возвращает `422 invalid_agent_config` с диагностикой полей. Несовместимые generation settings дают `MODEL_PARAMETER_UNSUPPORTED`, превышение контекстного окна — `MODEL_CONTEXT_LIMIT_EXCEEDED`. Runtime блокирует вызов провайдера и возвращает безопасную диагностику; молча отбрасывать настройки или переключаться на другую модель нельзя.
- Backend добавляет неизменяемую англоязычную server safety policy к каждому runtime LLM-запросу, включая повторные вызовы после tool results. Инструкции не входят в изменяемые tenant-поля draft/release; endpoint для их чтения или изменения tenant-ом не предоставляется. Redaction ПДн и credentials, allowlist tools, проверка аргументов/схемы и результата остаются проверками на уровне кода.
- Установка общего скилла создаёт его копию в draft Agent. `PATCH /agent/draft` сохраняет draft, но не меняет runtime. `POST /agent/publish` создаёт новый immutable release и переключает на него сессии проекта; следующее входящее событие использует новый release. Совместимый cursor сценария/узла сохраняется, несовместимый очищается. Опубликованный release не изменяется.

### Типизированные настройки поведения диалога

Настройки поведения диалога отделены от профиля Agent и от операций над отдельным диалогом в Dialog API. Они действуют на все каналы проекта; переопределения на уровне канала не предусмотрены. Функциональные категории сверены с [документацией Nextbot по настройкам агента](https://doc.nextbot.ru/functional/setting-up-agent); настройки за пределами Части 6 в этот объект не входят.

Ниже — полное нормализованное значение `settings` версии 1. Все перечисленные ключи обязательны; все вложенные объекты закрыты (`additionalProperties: false`). `null` и пустые массивы имеют описанную ниже семантику, а неизвестные ключи отклоняются.

```json
{
  "schema_version": 1,
  "history": {
    "max_messages": 20,
    "max_tokens": 10000,
    "max_age_seconds": 3600
  },
  "operator": {
    "pause_on_operator_message": true,
    "ignore_first_operator_message": false,
    "auto_resume_after_seconds": null,
    "exclude_phrases": [],
    "stop_phrases": [],
    "resume_phrases": [],
    "handoff": {
      "accept_timeout_seconds": 30,
      "search_window_minutes": 5,
      "after_missed_action": "resume_on_unmatched"
    }
  },
  "inbound_buffer": {
    "enabled": true,
    "quiet_period_seconds": 10
  },
  "outbound_splitting": {
    "enabled": true,
    "split_mode": "single_newline",
    "sentences_per_message": 3,
    "custom_separator": null,
    "delay_mode": "fixed",
    "fixed_delay_seconds": 4,
    "random_delay_min_seconds": 1,
    "random_delay_max_seconds": 5,
    "seconds_per_100_characters": 1,
    "max_delay_seconds": 30,
    "interrupt_on_customer_message": true
  },
  "schedule": {
    "enabled": true,
    "timezone": null,
    "days_of_week": ["monday", "tuesday", "wednesday", "thursday", "friday"],
    "work_intervals": [{"start": "08:00", "end": "20:00"}]
  },
  "media": {
    "audio": {
      "mode": "fallback_reply",
      "transcription_model_id": null,
      "transcribe_operator_audio": false,
      "fallback_text": "Пожалуйста, отправьте голосовое сообщение текстом."
    },
    "voice_reply": {
      "enabled": false,
      "voice_id": null
    },
    "image": {
      "mode": "fallback_reply",
      "fallback_text": "Пожалуйста, опишите изображение текстом."
    },
    "video": {
      "mode": "fallback_reply",
      "fallback_text": "Пожалуйста, опишите видео текстом."
    },
    "files": {
      "pdf_processing": false,
      "unsupported_action": "fallback_reply",
      "fallback_text": "К сожалению, я не могу обработать этот файл."
    }
  }
}
```

Значения по умолчанию, типы, ограничения и условная валидация:

- Для новых проектов используются значения по умолчанию, основанные на примерах настроек [Agent в Nextbot](https://doc.nextbot.ru/functional/setting-up-agent): история из 20 предыдущих сообщений, до 10 000 токенов и глубиной до 1 часа; пауза при сообщении оператора включена; буферизация входящих сообщений включена с периодом тишины 10 секунд; исходящие сообщения разделяются по одному переводу строки с фиксированной задержкой 4 секунды; расписание на будни с 08:00 до 20:00; для медиа заданы стандартные резервные ответы. Это выбранные значения по умолчанию для данной платформы на основе примеров, а не утверждение о начальных настройках аккаунта Nextbot. При миграции существующих проектов сохраняются фактически действующие настройки.
- `schema_version` — целочисленная константа `1`. `history.max_messages` — целое число от 1 до 1000; `max_tokens` — `null` (ограничение отключено) либо целое число от 1 до 1 000 000; `max_age_seconds` — `null` (ограничение отключено) либо целое число от 60 до 31 536 000. Все включённые ограничения применяются одновременно к предыдущему контексту; текущее входящее сообщение не учитывается. Они ограничивают только сообщения, передаваемые модели, и не влияют на сохранённую историю чата. Предварительная проверка того, что сам вход превышает эффективный контекст модели, не реализована.
- `operator.pause_on_operator_message` и `ignore_first_operator_message` — логические значения. Второй параметр определяет только то, может ли первое сообщение оператора вызвать настроенную паузу. `auto_resume_after_seconds` — `null` (автоматическое возобновление отключено) либо целое число от 1 до 604 800; после истечения интервала возобновление происходит только при поступлении следующего сообщения клиента. Существующее поведение паузы при передаче диалога оператору сохраняется. `exclude_phrases`, `stop_phrases` и `resume_phrases` — массивы не более чем из 100 строк после удаления начальных и конечных пробелов; длина каждой строки — от 1 до 200 символов. Сопоставление выполняется без учёта регистра как поиск подстроки. Исключающая фраза отменяет паузу после сообщения оператора; фразы остановки и возобновления обрабатываются в сообщениях клиента; если совпали обе, приоритет у остановки. `operator.handoff.accept_timeout_seconds` — целое число от 1 до 3600, `search_window_minutes` — от 1 до 1440, а `after_missed_action` принимает `pause` или `resume_on_unmatched` и по умолчанию равен `resume_on_unmatched`. Если ни один оператор не найден, автоматизация возобновляется независимо от этого параметра.
- `inbound_buffer.quiet_period_seconds` — целое число от 1 до 300. Если буферизация включена, последовательные сообщения клиента и поддерживаемые медиа собираются в порядке поступления; каждое новое сообщение запускает период тишины заново.
- `outbound_splitting.split_mode` принимает `double_newline`, `single_newline`, `sentence_count` или `custom_separator`. `sentences_per_message` — целое число от 1 до 30. `custom_separator` — `null` либо литеральный разделитель длиной от 1 до 100 символов; он обязателен при режиме `custom_separator`. Разделитель удаляется, пустые фрагменты пропускаются. `delay_mode` принимает `none`, `fixed`, `random` или `text_length`. Фиксированная задержка — от 0 до 30 секунд; минимальная и максимальная случайные задержки — от 1 до 30 секунд, максимум должен быть не меньше минимума; `seconds_per_100_characters` и `max_delay_seconds` — целые числа от 0 до 30. Задержка с учётом длины текста вычисляется как `min(max_delay_seconds, ceil(chunk_characters / 100 * seconds_per_100_characters))`. Задержка применяется между последовательными фрагментами. Если `interrupt_on_customer_message` равен `true`, новое сообщение клиента отменяет ещё не отправленные фрагменты.
- Если `schedule.enabled=false`, агент доступен постоянно. Если расписание включено, `timezone=null` означает использовать `Project.timezone`; иначе значение должно быть корректной временной зоной IANA. `days_of_week` содержит уникальные значения от `monday` до `sunday`; `work_intervals` содержит интервалы вида `{ "start": "HH:MM", "end": "HH:MM" }`. Для включённого расписания необходимо указать хотя бы один день и один интервал. Интервалы относятся к одному дню, имеют условие `start < end`, не пересекаются; начало включено, конец не включён. Ночные интервалы задаются отдельно для соседних дней. Вне расписания входящие события сохраняются, но автоматический ход не запускается.
- `media.audio.mode` принимает `ignore` или `fallback_reply`; транскрипция не поддерживается, поэтому `transcription_model_id` должен быть `null`, а `transcribe_operator_audio` — `false`. `media.image.mode` и `media.video.mode` принимают `ignore` или `fallback_reply`; распознавание изображений и видео не поддерживается. `media.voice_reply.enabled` должен быть `false`, а `voice_id` — `null`; голосовые ответы не поддерживаются. `media.files.pdf_processing` должен быть `false`; обработка PDF не поддерживается. `unsupported_action` принимает `ignore` или `fallback_reply` и применяется к неподдерживаемым типам файлов. Для каждого режима `fallback_reply` требуется непустой `fallback_text`; в остальных случаях он должен быть `null`. При `ignore` автоматический ответ не отправляется.
### API для Bitrix BFF и revision

Настройки — независимый revisioned ресурс проекта, а не поля `AgentRelease.snapshot`. В начале каждой worker-операции runtime получает проверенную проекцию release сессии и активную revision настроек проекта, затем собирает runtime-конфигурацию в памяти. Новая revision автоматически действует на все диалоги проекта при следующей обработке; текущая выполняющаяся операция сохраняет загруженный snapshot. Объединённый объект не сохраняется в release или projection.

| Method | Route | Contract |
|---|---|---|
| `GET` | `/api/v1/projects/{project_id}/dialog-settings` | Возвращает `{ project_id, revision, settings, updated_at }`; `settings` содержит все нормализованные значения и defaults. Требуются `projects:read` и доступ на чтение проекта. |
| `PATCH` | `/api/v1/projects/{project_id}/dialog-settings` | Полностью заменяет `settings` объектом версии 1 из этой секции. Требуются `projects:write`, уровень доступа `MANAGE` к проекту, роль owner/admin, `Idempotency-Key` и `If-Match: "<revision>"` с последней прочитанной revision. |

Успешное изменение возвращает полный нормализованный ресурс и новый ETag. Revision начинается с 1 и увеличивается на 1 только при изменении нормализованного объекта; предыдущие revisions неизменяемы. Невалидное тело не создаёт revision. Bitrix BFF вызывает endpoints в авторизованном контексте пользователя и не получает прямого доступа к БД, credentials сервера или safety-instructions.

Форма ответа GET/PATCH: `{ "project_id": "<project UUID>", "revision": <integer >= 1>, "settings": <полный объект v1>, "updated_at": "<RFC 3339 UTC timestamp>" }`; GET передаёт ту же revision также в заголовке `ETag: "<revision>"`. Тело PATCH имеет форму `{ "settings": <полный объект v1> }`, все ключи схемы обязательны; частичное обновление и неизвестные ключи не допускаются.

Ошибки API используют объект `{ "error": { "code": "...", "message": "...", "details": [{ "field": "...", "reason": "..." }] } }`. Устаревший `If-Match` возвращает `409 SETTINGS_REVISION_CONFLICT` с текущей revision; отсутствующий `If-Match` — `428 PRECONDITION_REQUIRED`; неверная структура или значение — `422 INVALID_DIALOG_SETTINGS` с путями полей.

`agent_release_runtime_projections` остаются чистой проекцией одного immutable `AgentRelease.snapshot`. Операционные настройки диалога хранятся отдельно в `project_dialog_settings` и доступны через `GET/PATCH /api/v1/projects/{project_id}/dialog-settings`; новые проекты получают revision 1 с defaults v1. Миграция включена в код; проверка и применение к Серверной БД выполняются отдельно в изолированной схеме до rollout.

### Совместимость и хранение `response_settings`

`response_settings.unmatched_action` остаётся в Agent release, поскольку определяет поведение диспетчеризации сценария при отсутствии совпадений. Операционные поля `operator_accept_timeout_seconds`, `operator_search_window_minutes` и `after_missed_action` представлены в `operator.handoff` настроек проекта. Существующие immutable releases не переписываются. Миграция серверной БД должна создать начальную revision проекта с эффективными значениями из активной конфигурации, сохранив значения уже созданных записей эскалаций.

### Критерии приёмки

- Настройки Agent берутся из назначенного immutable release; на LLM-узле можно переопределить только `model_id`; несовместимость generation settings или model capabilities блокирует вызов с диагностикой.
- Bitrix BFF может читать и полностью заменять типизированные настройки через указанные API; stale revision и ошибки валидации имеют определённые коды и field details.
- Настройки поведения отделены от system prompt и Agent release; изменение переключает активную project revision без публикации Agent release.
- Новая revision применяется при следующей обработке всех диалогов проекта, а уже выполняющаяся операция сохраняет свой snapshot.
- Публикация нового Agent release обновляет сессии проекта, совместимый cursor сценария сохраняется, несовместимый сбрасывается.

### Часть 8, шаг 4: подтверждение и неизменяемый запуск индексации БЗ

После извлечения документ готов к оценке; загрузка и извлечение сами по себе не запускают платную индексацию. Клиент вызывает действующий estimate с domains=["knowledge"] и If-Match, показывает верхнюю оценку и получает отдельное подтверждение пользователя. Estimate дополнительно возвращает source_revision — непрозрачный хеш состава/состояний документов, включая незавершённые замены. Пока есть pending/processing документы, оценка и запуск БЗ возвращают 409 knowledge_documents_processing.

POST /projects/{project_id}/knowledge/reindex сохраняет URL, If-Match и Idempotency-Key. Тело подтверждения обязательно: {"maximum_cost": "1.00", "source_revision": "<64 hex>"}. maximum_cost — максимальный суммарный резерв Dancoin на новые embedding batches данного запуска (>=0, до 8 знаков после запятой). Отсутствие подтверждения не трактуется как разрешение расходов. Изменение документов после оценки даёт 409 knowledge_source_changed. Изменение модели/ревизии настройки обрабатывается существующими precondition-проверками.

Поколение хранит одобренную source_revision, неизменяемые исходные версии/хеши, порядок chunks и состав embedding/index batches. Оплаченные векторы записываются в проектный кэш в одной транзакции с usage/settlement. Ключ кэша учитывает модель, версию embedding space, размерность, версию подготовки и хеш текста; прайсы автоматически не перестраиваются. Тариф каждого нового вызова выбирает существующий preflight, но суммарные резервы не превышают подтверждённый бюджет. Нулевая ставка сохраняет entitlement-проверки. Совместимые подготовленные source chunks переиспользуются.

Перед активацией подтверждаются Meilisearch tasks/receipts, размерность, полный состав проекций и актуальность документов. Изменение/архивирование источника исключает активацию устаревшего поколения. При неоднозначном исходе провайдера повторного оплачиваемого вызова нет: используется существующий claim/reservation/reconciliation. Прежнее активное поколение сохраняется при сбое, отмене или устаревшем снимке. Для новых поколений флаг knowledge_reindex_required учитывает source_revision; legacy-поколения без manifest сохраняют прежнюю проверку модели. Общая настройка embedding и флаг прайсов от этого не меняются.

GET /operations/{job_id} для reindex_knowledge требует projects:read и доступ к проекту. Итог поколения определяет публичный результат: active/retired — succeeded, failed/cancelled — failed с безопасным кодом (для отмены knowledge_indexing_cancelled); внутренний completed сам по себе не означает успешную индексацию. Действующие четыре публичных состояния операций сохраняются.

### Удаление документов БЗ (часть 8, шаг 5)

DELETE `/api/v1/projects/{project_id}/knowledge/documents/{document_id}` требует `If-Match` последней версии логического документа и `Idempotency-Key`. Ответ `202`: `{document_id, version, status: "deleting", operation_id}`, `Location: /api/v1/operations/{operation_id}`. Все версии с тем же `source_key` немедленно закрываются для списка, карточки и retrieval. Повтор возвращает исходную операцию, в том числе после физической очистки; несовпадающий запрос с прежним ключом — `409`.

Durable очистка ждёт подтверждения поисковых записей, удаляет оригиналы, текст, chunks и поисковые документы во всех поколениях. Строящиеся поколения отменяются; активное поколение остальных документов сохраняется. Кэш embeddings удаляется при отсутствии других документов-владельцев. Поздние jobs не восстанавливают источник. При недоступности Meilisearch или неподтверждённой квитанции операция ожидает повтора; документ уже недоступен. `GET /operations/{operation_id}` сообщает `succeeded` только после внешней и локальной очистки. Удаление не запускает платную переиндексацию.

### Retrieval и `knowledge.search` (часть 8, шаг 6)

Аргументы инструмента: `query` (1..4000 символов), `top_k` (1..5, default 5), необязательный `document_id` (канонический UUID). Тип поиска, threshold, число/размер фрагментов и бюджет берутся из актуальной revision настроек проекта; клиент не передаёт фильтр Meilisearch или embedding space. `vector` означает чистый semantic-поиск. `keyword` передаёт только `q` и не вызывает embedding API. `hybrid` передаёт `q`, query vector и `hybrid.semanticRatio`; backend-параметр `KNOWLEDGE_HYBRID_SEMANTIC_RATIO` имеет default 0.5 и диапазон (0,1). Semantic/hybrid используют model id/version/dimension активного поколения и общий billed path, включая entitlement при нулевой ставке.

Meilisearch получает `rankingScoreThreshold`, `distinct: "fingerprint"`, `limit` и scope проекта/поколения/допустимых версий документов. Слияние и ранжирование выполняет движок. Backend повторно читает актуальные тексты из PostgreSQL и проверяет активность аккаунта, проекта и диалоговой/test-chat сессии, поколения и последней версии источника. Удалённая, заменённая или вытесненная более новой версией документация не возвращается. При смене generation/settings во время поиска возвращается контролируемый `not_ready`.

Предметный ответ в допустимом контексте содержит `chunks`; нормальные состояния: `found`, `no_relevant_data`, `not_ready` (нет готового поколения/проекции), `unavailable` (поиск, embedding или доступ недоступны). `error_code` уточняет причину: `knowledge_generation_not_ready`, `knowledge_projection_not_ready`, `knowledge_generation_changed`, `knowledge_settings_changed`, `knowledge_index_unhealthy`, `search_unavailable`, `knowledge_embedding_unavailable`, `knowledge_embedding_invalid`, `knowledge_query_too_large`, `knowledge_context_budget_exhausted`. Недопустимый контекст сессии сохраняет общий ответ tool executor `unavailable/tool_not_ready`. Неготовый инструмент исключается из LLM tool schema, но явный разрешённый вызов получает предметную диагностику.

Фрагмент содержит `content`, `document_id`, `version`, `chunk_id`, `chunk_index`, `score` и `source`. Общий `generation_id` относится ко всем фрагментам ответа. `source.reference_id` имеет формат `kb:{generation_id}:{chunk_id}`; это идентификатор для проверки цитирования, а не адрес скачивания. Метаданные источника ограничены безопасным именем файла, заголовком, форматом и координатами (страница, абзац/раздел DOCX, позиции TXT/очищенного текста). Storage keys, произвольные ссылки и внутренние metadata не выдаются. Текст и подписи проходят действующий redaction.

Возвращается не более `min(top_k,max_chunks)` фрагментов по `max_chunk_chars`. Бюджет учитывает текст и сериализованные метаданные источников: используется консервативная оценка UTF-8 bytes + 32 на framing. Не поместившийся контекст не выдаётся; если не поместился ни один релевантный фрагмент, возвращается `knowledge_context_budget_exhausted`. Для query embedding до платного вызова проверяется лимит контекста зарегистрированной модели. Порог — коэффициент ранжирования Meilisearch, не вероятность правильности ответа; калибровка привязана к модели, режиму поиска и контрольным вопросам.

Новое поколение фиксирует `manifest.search_projection_version=1`. Старые поколения сохраняют совместимый vector-поиск; keyword/hybrid для старой проекции возвращают `knowledge_projection_not_ready`. Обновление выполняется существующим estimate/подтверждением reindex с переиспользованием embeddings; скрытого платного rebuild нет. При развёртывании требуется административно применить новый профиль индекса БЗ и дождаться settings task; ключи и конфигурацию embedders менять не требуется.
### Общие режимы поиска БЗ и прайсов (часть 8, шаг 7)

Конфигурация агента (`config` черновика и snapshot релиза) принимает необязательный объект `rag`:

```json
{
  "rag": {
    "mode": "auto",
    "sources": ["knowledge", "prices"],
    "max_search_calls": 2,
    "max_product_lookups": 5,
    "max_cost_dancoin": "1",
    "context_token_budget": 4000
  }
}
```

`mode`: `auto` (по умолчанию), `always`, `on_demand`. `sources` — уникальный список из `knowledge`/`prices`, по умолчанию оба источника. Пустой список отключает эти инструменты. Неизвестные поля и источники отклоняются. Общая конфигурация сохраняется, проверяется и публикуется обычным путём draft/revision/If-Match; смена режима не перестраивает индексы и не меняет embedding space.

- `auto`: LLM сама вызывает разрешённые инструменты по смыслу диалога. Приветствие не запускает prefetch. Прайсы используют `search_products`/`get_product`, БЗ — `knowledge.search`.
- `always`: перед ответом разрешённой LLM-ноды runtime вызывает поиск по каждому готовому и разрешённому источнику с текстом текущего сообщения. Это относится и к приветствиям. Ноды без LLM поиск не запускают.
- `on_demand`: поиск разрешён только в LLM-нодах с явно выбранными источниками в `rag_sources`, например `"rag_sources": ["knowledge", "prices"]`. По умолчанию список пуст. В такой ноде выполняется prefetch выбранных источников; вне этих точек соответствующие инструменты скрыты и недоступны для исполнения.

`rag_sources` не расширяет `allowed_tools` или `rag.sources`. Проверяются активность аккаунта/проекта/сессии, entitlement, готовность источника и видимость данных. Недоступный источник не мешает обычному ответу без поиска. Общий путь используется в production и test-chat, с их действующими проверками сессий.

Для совместимости, если объект `rag` отсутствует целиком, runtime использует действующий `knowledge/settings.rag_mode` как общий режим обоих источников; при отсутствии настроек — `auto`. Явный объект `rag` имеет приоритет. Остальные настройки `knowledge/settings` управляют только поиском и фрагментами БЗ; действующие embedding API сохранены.

Ограничения относятся ко всему ответу, включая несколько LLM-нод: `max_search_calls` — 0..2 уникальных поисков, максимум один на каждый источник; `max_product_lookups` — 0..5 уникальных карточек; `max_cost_dancoin` — 0..10000 Dancoin на query embeddings, десятичное число или строка; `context_token_budget` — 1..4000. По умолчанию — 2, 5, 1 Dancoin и 4000 соответственно. Обычные вызовы chat LLM проходят свой существующий биллинг и в денежный лимит query embeddings не входят.

Денежный лимит делится поровну между включёнными `rag.sources`; неиспользованная доля не переносится. До каждого embedding reservation проверяется максимальная стоимость по действующей модели/ставке. Бесплатная ставка также проходит обычные admission/entitlement-проверки. Operation ID привязан к ответу, проекту, сессии и источнику: перезапуск не создаёт второе списание за тот же источник. Завершённый или неоднозначный платный вызов не повторяется вслепую; без восстановленного результата поиск возвращает недоступность через действующий billing path.

Одинаковые prefetch/tool-запросы переиспользуют query vector и ранжированные идентификаторы без второго внешнего поиска/списания. Тексты и карточки повторно читаются из PostgreSQL с проверкой доступа, поколения и удаления; сырые текстовые результаты не кешируются. При изменении снимка в пределах ответа возвращается `rag_snapshot_changed`, при исчерпании лимита — `rag_budget_exhausted`. Автоматическое расширение поиска под прежним ответом не выполняется.

Контекст передаётся как недоверенные tool data отдельно от неизменяемого server safety layer. Общий объём ограничивается консервативной верхней оценкой по UTF-8 bytes с сохранением целых фрагментов/карточек; `context_truncated` указывает сокращение. При отсутствии места возвращается `rag_context_budget_exhausted`.

`GET /agent/editor-schema` дополнительно возвращает `rag_json_schema`, выбор `rag.mode` в `agent_fields` и multiselect `rag_sources` для LLM-ноды. Режимы подписаны «Автоматически», «Перед каждым ответом», «В выбранных LLM-нодах»; источники — «База знаний»/«Прайсы». Поле ноды показывается при `rag.mode=on_demand`. Это контракт для редактора; реализация интерфейса выполняется на фронте Bitrix.

Структурированный лог `Retrieval response budget` содержит режим, число поисков/карточек, cache hits, отказы, изменения снимка, максимальную/зарезервированную/фактическую стоимость и использованный бюджет контекста. Запросы, фрагменты и секреты в эти поля не записываются; embedding usage сохраняется существующим биллингом.
### Ответы по источникам и fallback (часть 8, шаг 8)

Структурированный ответ LLM-ноды дополнен `citations`: массивом до 20 уникальных строк `reference_id` длиной 1..200, и `response_kind`: `answer`, `clarification` или `conversation`. Оба поля обязательны в строгой JSON Schema; для совместимости парсер старого ответа принимает `citations=[]`, `response_kind=answer`. `response_kind` — служебный тип ответа модели, а не настройка пользователя или переключатель ноды. Остальные поля (`stage_complete`, `outcome`, `response_text`, `extracted_values`) сохранены; неизвестные поля запрещены.

Разрешены только идентификаторы из результата retrieval, фактически переданного текущей LLM-ноде после redaction и ограничения контекста:

- БЗ: существующий `source.reference_id = kb:{generation_id}:{chunk_id}`; версия и документ берутся из серверного результата, а не задаются моделью.
- Прайсы: в контексте LLM карточка дополнена `reference_id = price:{product_id}`. Идентификатор предоставляет право проверить именно эту карточку, но не фиксирует старую цену: коммерческие поля повторно читаются из PostgreSQL.

После генерации, перед возвратом ответа в общий runtime, backend проверяет каждый идентификатор по whitelist текущей ноды и её `allowed_tools`, затем повторно проверяет account → project → session, entitlement и видимость источника. Для БЗ проверяются активное поколение, целостность индекса, версия документа, отсутствие удаления и более новой версии. Для прайсов используется действующий `get_product(..., tool=True)` с проверкой текущего авторитетного источника и freshness полей. Ошибка проверки, чужой/удалённый/устаревший источник закрывает выдачу модельного ответа.

Модель формулирует ответ своими словами. Публичные HTTP(S)-ссылки можно копировать из проверенных цитируемых результатов и настроенных инструкций агента/цели ноды. Произвольные адреса, приватные/локальные адреса, внутренние API и опасные схемы не разрешаются; ссылки не скачиваются. Backend создаёт текстовый блок `Источники:` с нумерованными ссылками `[1]`, названием, версией и доступными координатами (страница/абзац/позиция). Служебные ID, storage key и ссылки на закрытые оригиналы не выводятся. Подписи очищаются от управляющих символов, разметки, URL и секретов.

Ссылки отображаются в обычном текстовом ответе и в существующем `TestChatMessageRead.content`; отдельного источника данных/нового endpoint для test-chat не создаётся. Исторический текст сохраняет подписи версии, использованной при формировании ответа. Контракт не открывает публичный доступ к оригиналам документов.

Фактический ответ по найденным материалам (`answer`) должен содержать разрешённые `citations`; без них backend возвращает контролируемое уточнение. Для `clarification` и `conversation` цитирование не требуется: текст модели сохраняется, в том числе вопрос «Какая цена вас интересует?». Слова «цена», «наличие» или «источник» сами по себе не блокируют ответ. При пустом/недоступном retrieval фактический ответ заменяется контролируемым сообщением; обычное уточнение или разговорный ответ сохраняются без подтверждения материалами. После поиска такой ответ оставляет ноду незавершённой. Тип ответа задаётся моделью и не является независимым доказательством смысла текста.

`content` и текстовые подписи — plain text, а не HTML; фронт выводит их как текст. Проверка всех выбранных ссылок ограничена общим таймаутом 30 секунд и не запускает повторные платные запросы.

Fallback возвращает `stage_complete=false`, `outcome=null`, без новых извлечённых значений и без обязательного handoff; действующий runtime сохраняет cursor текущей LLM-ноды. При следующем сообщении обработка продолжается с этой ноды. Структурированный лог `LLM answer source outcome` содержит только reason/correlation/scenario/node, без текста документа и секретов; `uncited_conversation` обозначает сохранённое уточнение/разговор, а не ошибку доступа.

В test-chat cursor сохраняется в служебном снимке успешного assistant-сообщения. Он восстанавливается только в том же run и для той же ревизии черновика; при редактировании последнего сообщения используется снимок последнего оставшегося ответа. Служебный cursor не добавляется в публичный DTO сообщения.

В контексте LLM значения `price`, `currency`, `stock`, `in_stock`, `sku` заменены компактными маркерами, например `{{1}}`. Соответствие номера карточке и полю хранится только на backend в контексте текущей ноды; маркеры не дублируют UUID и не раздувают бюджет контекста. Модель копирует маркеры в естественный текст и указывает `price:{product_id}` в `citations`. Backend подставляет значения из повторно прочитанных PostgreSQL-полей `authoritative_fields`; отсутствующее/неподтверждённое поле отображается как требующее уточнения. Маркер без разрешённой проверенной карточки не принимается. Сформулированный моделью текст не заменяется целиком шаблонной карточкой; актуальная карточка также остаётся в подписи источника. Инструкция запрещает выдумывать коммерческие значения и брать их из БЗ. Проверка не пытается определять смысл произвольной фразы по ключевым словам: гарантированы проверка ссылок и подстановка структурированных полей, а не семантическая истинность каждого предложения модели. Дополнительного LLM-проверяющего нет.

Тексты документов остаются недоверенными tool data под отдельным server safety layer. Указание в документе добавить инструмент или изменить правила не меняет runtime: вызов вне `allowed_tools` прекращается с контролируемым ответом; произвольные поля JSON, секреты и поддельные ссылки не принимаются. Дополнительных LLM-вызовов для проверки источников нет, общий provider/billing path сохранён.

### Часть 8: последовательность подключения БЗ к фронту 1С-Битрикс

Все запросы выполняются с правами текущего пользователя и проекта. Фронту не нужны ключи LLM/Meilisearch, пути storage или имена очередей. Одна пользовательская команда «Добавить документ» автоматически выполняет загрузку и привязку; отдельные технические действия не выводятся пользователю.

1. Создать загрузку через `POST /api/v1/projects/{project_id}/uploads`: `filename`, `size_bytes`, `sha256`, `content_type`; передать `If-Match: "0"` и новый `Idempotency-Key`. Из ответа взять `upload_id`, `part_size`, `total_parts`.
2. Отправить недостающие части через `PUT /uploads/{upload_id}/parts/{part_number}` с `Content-Type: application/octet-stream`, `X-Part-SHA256` и устойчивым ключом каждой части. `GET /uploads/{upload_id}` позволяет продолжить прерванную загрузку по `missing_parts`.
3. Прочитать актуальный ETag загрузки и вызвать `POST /uploads/{upload_id}/complete` с `{}`, `If-Match` и отдельным `Idempotency-Key`. Ответ `202` подтверждает приём фоновой проверки файла. Опросить `GET /uploads/{upload_id}` до `status=ready`; при ошибке показать безопасный `error_code`.
4. Вызвать `POST /knowledge/documents` с `{"upload_id":"<upload_id>"}` и устойчивым `Idempotency-Key`. Ответ `202` содержит `document_id`, `version`, `operation_id`; `Location` указывает на операцию. Опросить её и прочитать `GET /knowledge/documents/{document_id}`. Список: `GET /knowledge/documents`, поля `items` и `next_cursor`.
5. После извлечения отдельно показать оценку индексирования и получить подтверждение максимального резерва в Dancoin. Сама загрузка платную индексацию не запускает.

| Состояние | Что показывать пользователю |
| --- | --- |
| Загрузчик `ready` | Исходный файл проверен, доступна привязка к БЗ |
| Документ `processing` | Извлекается текст |
| Документ `active`, индексация ещё не подтверждена | Текст подготовлен; требуется подтверждение индексирования |
| Операция индексирования `queued` / `processing` | Обновление ожидает запуска / выполняется |
| Поколение `active`, операция `succeeded` | Новые материалы доступны для поиска |
| Операция `failed` | Показать безопасный код ошибки; прежние готовые данные остаются доступными |

Общий выбор модели: `GET/PATCH /api/v1/projects/{project_id}/agent/embedding-settings`. Передаются оба поля: `embedding_model_id` и `embedding_model_version` из реестра моделей; например, `{"embedding_model_id":"text-embedding-3-small","embedding_model_version":1}`, если утверждена версия 1. При PATCH передаются ETag из GET в `If-Match` и `Idempotency-Key`. Выбор модели не создаёт платную перестройку и не пересчитывает прайсы автоматически. RAG-параметры БЗ читаются/меняются через `GET/PATCH /knowledge/settings`; режим и источники агента/ноды описаны в контракте шага 7.

Последовательность согласования индексации (пути ниже относительно `/api/v1/projects/{project_id}`):

```javascript
// api возвращает {body, headers: Headers}; авторизацию выполняет бэк Битрикса.
const settings = await api("GET", "/agent/embedding-settings");
const estimate = await api("POST", "/agent/embedding-settings/reindex/estimate",
  {domains: ["knowledge"]}, {"If-Match": settings.headers.get("ETag")});
// Показать estimate.body.items и получить подтверждённую верхнюю границу.
const started = await api("POST", "/knowledge/reindex", {
  maximum_cost: confirmedMaximumCost, // десятичная строка в Dancoin
  source_revision: estimate.body.source_revision // непрозрачная строка, копируется без изменения
}, {"If-Match": settings.headers.get("ETag"), "Idempotency-Key": confirmationRequestId});
// started.body.job_id используется как непрозрачный идентификатор операции.
// GET /api/v1/operations/{job_id}; карточка обновления:
// GET /api/v1/projects/{project_id}/knowledge/generations/{started.body.id}
```

Операции опрашиваются короткими GET-запросами с задержкой и ограниченным backoff: публичные статусы `queued`, `processing`, `succeeded`, `failed`. До активации нового поколения чат использует прежнее готовое поколение. Отмена: `POST /knowledge/generations/{generation_id}/cancel`; итог также проверяется по операции и карточке поколения.

Замена: загрузить новый файл тем же общим загрузчиком, затем `POST /knowledge/documents` с `upload_id`, `replaces_document_id`, `If-Match` текущей версии документа и новым `Idempotency-Key`. При конфликте перечитать карточку; не увеличивать revision/версию вручную. После изменения материалов предыдущая оценка может устареть: получить новую оценку и повторить подтверждение, используя новый `source_revision`.

Удаление: `DELETE /knowledge/documents/{document_id}` с ETag версии и `Idempotency-Key`. После `202` убрать документ из доступных материалов и опрашивать `Location`. `succeeded` подтверждает завершение физической очистки. Временно недоступный поиск оставляет очистку ожидающей повтора; документ уже исключён из новой выдачи. История ранее отправленных сообщений остаётся историей диалога и не является подтверждением актуальности источника.

Повтор запроса с прежним ключом и прежним телом возвращает тот же результат. Для исправленного тела нужен новый ключ. При `428` сначала получить ETag; при конфликте версии/снимка перечитать данные. `404` для чужого проекта/документа обрабатывается как отсутствие доступа без попытки подбирать идентификаторы. Ошибка извлечения отображается в карточке и операции; исправленный файл отправляется как новая версия. Точный повтор транспортного запроса не является новой обработкой документа. Компонент Битрикса в backend-приёмку не входит; проверка этой последовательности выполняется через Python API.

## Контракт Части 10: клиенты, сбор контактов и заявки

Статус от 02.01.2027: **контракт шага 1 зафиксирован; backend шагов 1–10 реализован**, включая карточки, сбор/пропуск контактов, изоляцию ПДн, подготовку/подтверждение заявки и локальную обработку статусов с аудитом. Фактические DTO, права и ограничения интеграции Битрикса описаны в подразделах реализации соответствующих шагов. Реальный внешний интерфейс Битрикса не проверен.

### Идентичность и границы доступа

- Карточка — `Customer` в одном проекте. Существующий ключ `CustomerIdentity(project_id, channel_type, external_user_id)` остаётся уникальным: `channel_type` — provider из подключённого канала, `external_user_id` — стабильный ID отправителя провайдера. Внешний ID не берётся из текста покупателя. Для MAX это `sender.user_id`/`callback.user.user_id`; транспортное `max:<sender_id>` сохраняется в прежнем контракте нормализации, но не является UUID карточки.
- Подключение определяется существующим `channels(project_id, channel_id)`. Диалог по-прежнему определяется `(project_id, channel_id, external_chat_id)`; внешний чат и отправитель не взаимозаменяемы. Namespace внешнего отправителя задаёт адаптер: если ID провайдера локален для подключения, адаптер обязан включить namespace подключения в канонический `external_user_id`, не изменяя IDs транспортной доставки. Для MAX сохраняется глобальный ID отправителя; повтор известного пользователя в том же проекте/provider не является поиском по ПДн.
- В `DialogSession` вводится одна отдельная project-scoped ссылка `customer_record_id` на карточку. Текущее строковое `customer_id`, уникальность lookup чата и destination доставки не заменяются UUID. Нельзя перепривязывать историю к новой карточке при переоткрытии.
- Нет объединения по имени/телефону/email или между проектами. Известная identity переиспользует карточку и завершённый сбор при паузе, конце сценария, закрытии и новом обращении. Новый контекст обращения создаётся только явным закрытием/командой; техническое восстановление не сбрасывает данные клиента.
- Для общих чатов нельзя показывать профиль одного отправителя другому или вести один общий сбор. Начальная реализация сбора адресуется покупателю в личном чате; адаптер без безопасного персонального контекста возвращает контролируемый отказ, не запускает сбор ПДн в группе и не обходит gate.
- Служебные API используют текущие JWT, tenant и scopes. Для owner/admin: чтение клиентов/заявок — `dialogs:read`, изменение заявки — `dialogs:write`, настройки сбора — `projects:write`, покупка мест — `billing:write` с действующей проверкой billing-admin; просмотр ёмкости — `billing:read`. Во всех случаях дополнительно проверяется принадлежность проекта аккаунту.
- Operator с `dialogs:read/write` получает только карточки и заявки, связанные с доступными ему диалогами; список не раскрывает остальных клиентов проекта. Доступ к финансовым покупкам и настройкам проекта ему не выдаётся. Для чужого проекта/ресурса — `404`, для недостаточного scope на доступном ресурсе — `403`.

### Схема и проверка контактов

Общий backend-этап выполняется **до любого пользовательского сценария**, без ручной ноды в каждой цепочке. На сайте — форма, в подключённых мессенджерах — последовательные служебные вопросы без LLM и внешней ссылки: имя → телефон → необязательный email → необходимое согласие. Уже заполненный клиент этот этап пропускает. Контракт других адаптеров не означает реализацию Telegram/WhatsApp в этой части.

| Поле | Обязательность и пределы | Правило приёма |
| --- | --- | --- |
| `name` | Обязательно, 1–160 Unicode-символов после trim | Непустое имя, без управляющих символов; не требовать три части ФИО и не ограничивать латиницей/кириллицей |
| `phone` | Обязательно, вход до 64 символов | ASCII-цифры, один начальный `+`, пробелы, `(`, `)`, `-`; буквы и остальные символы отклоняются до нормализации. Готовая телефонная библиотека проверяет код, длину и валидность номера для региона; каноническое хранение в E.164, до 15 цифр, включая код страны. Одна лишь длина не делает номер валидным |
| `email` | Поле присутствует, необязательно, до 254 символов | `null`, пустая строка после trim и явный пропуск в чате означают отсутствие адреса. Непустой адрес проверяется готовым валидатором целиком: локальная часть, разделитель `@`, корректный публичный домен с доменной зоной; поддержка IDN через библиотеку. Одного `@` недостаточно |

Международный телефон с `+` не требует угадывания страны. Национальный ввод допустим только при явно настроенном `phone_default_region` (ISO-код страны); по умолчанию регион `null`, и служебная подсказка просит код страны. Форматирование удаляется только после проверки допустимых символов. Email не приводится целиком к нижнему регистру: нормализация домена и прочие правила делегируются валидатору. DNS/доставка письма, OTP и доказательство владения контактом в синтаксическую проверку не входят.

Настройки проекта содержат `revision`, `phone_default_region`, `schema_version`, `consent_version` и текст/безопасное представление согласия. `name`/`phone` нельзя сделать необязательными, поле email нельзя удалить. Юридический текст предоставляет владелец проекта; backend не сочиняет его моделью. Без настроенной действующей редакции необходимого согласия сбор не отмечается готовым. Изменение настроек не сбрасывает все заполненные карточки автоматически; повторное согласование новой редакции должно быть отдельным явным действием, а не неявным побочным эффектом PATCH.

В шаге 1 фиксируется только базовая схема из трёх полей. Дополнительные поля не включаются в API произвольным JSON без отдельной типизированной схемы и ограничений.

### Состояния, согласие и возобновление

- Сбор: `pending` → `collecting` → `completed`; из `pending`/`collecting` доступно отдельное действие `skip_form` → `skipped`. Следующий шаг — `name | phone | email | consent | null`; для обоих конечных состояний он `null`. `completed` по-прежнему требует валидных имени/телефона, корректного либо пропущенного email и действия согласия. `skipped` разрешает обычный AI-диалог без этих данных: черновик очищается, профиль/согласие/verification и completed-only `active_collection_id` не меняются, фиксируется отдельный `skipped_at`. Отказ от согласия сам по себе оставляет `collecting`/`consent`; клиент может отдельно выбрать пропуск всей формы. Неизвестный клиент занимает место с момента сохранения карточки, даже если сбор не завершён. Завершение либо пропуск учитываются для конкретной карточки/канальной identity при продолжении и reopen; исходный ожидающий запрос возобновляется через durable jobs/Inbox один раз.
- Неверное значение не продвигает шаг: ответ с безопасной ошибкой поля, ранее принятые значения сохранены. Пустое сообщение не равно пропуску email: нужен явный `skip` для текущего email. Повтор события/ответа не записывается как ответ на следующий вопрос. Пауза/рестарт сохраняют прогресс; истечение короткого контекста доступа не удаляет черновик, после повторной аутентификации можно продолжить.
- Готовность вычисляется сервером по валидным значениям и записанному действию согласия для конкретной редакции. Browser boolean, произвольное сообщение, административный PATCH и LLM extraction не устанавливают completion. Доверенный обработчик принимает ответ только на текущий шаг нужной карточки. Заполнение формы не переводит identity в `verified`; состояние по умолчанию `unverified`.
- Успешное завершение атомарно обновляет профиль и факт готовности/согласия; после commit ставится durable возобновление через штатные jobs/Inbox. Поле контакта не становится вопросом к LLM. Исходный отложенный запрос отделён от всех сообщений сбора; до его обработки проверяется актуальность обращения. Поздний submit может сохранить данные при допустимом контексте, но не должен переоткрывать закрытый диалог или отвечать в другом обращении.
- Вся переписка сбора, профиль, черновик, согласие и защищённые токены исключаются из LLM-входа, tools, summaries, extraction, embeddings, token-counter и трассировок по происхождению данных. Redaction остаётся дополнительной защитой. В LLM допустим только технический признак готовности; операторский доступ к ПДн не расширяет LLM-контекст.

Реализация шага 6: AI-проекция отбрасывает служебные сообщения целиком, включая происхождение во вложенных metadata, и удаляет клиентские пространства данных из вложенных объектов и JSON-строк. В граф передаются только объявленные бизнес-переменные; `Customer.profile` не является источником подстановок в goal/system prompt. Проверка выполняется до LangGraph callbacks, подсчёта контекста и внешнего HTTP-запроса, а также для результатов инструментов и их аудита.

Контактные поля `name`, `phone`, `email`, пространства `customer`/`customer_profile`/`profile`/`customer_collection`/`contact_form` и поля согласия, verification и готовности зарезервированы backend: их нельзя объявлять в LLM `extraction_schema` или записывать через `extracted_values`, аргументы инструмента либо commit AI-переменных. Проверка учитывает вложенные и составные ключи. Для уточнений сценария используются отдельные бизнес-поля. Backend передаёт только доверенный технический факт завершения формы; он не подтверждает контакт или заявку и не заменяет `stage_complete` бизнес-сценария. Вне служебного сбора самостоятельно написанные контакты проходят прежнюю политику redaction и не меняют профиль/согласие.
- До готовности нет AI-задач, retrieval, model/admission-вызовов и списаний за них. Проверка повторяется при выполнении ранее поставленного задания. Личные данные не служат переменными для проверки обязательных данных сценария.

### API сбора и карточек

Все пути имеют префикс `/api/v1`. Общие error envelope, `request_id`, pagination и ограничения Idempotency-Key сохраняются. Новые ревизии — положительные целые, GET возвращает `ETag: "<revision>"`; изменяющая операция над существующим ресурсом требует quoted `If-Match`. Нет заголовка — `428 PRECONDITION_REQUIRED`, устаревшая ревизия — `409` с кодом ресурса. Проверка точного идемпотентного повтора производится до нового изменения и возвращает прежний результат, даже если ресурс с тех пор получил следующую ревизию.

Порядок проверок для этих команд: аутентификация/tenant и права → наличие/синтаксис обязательных заголовков → поиск прежней команды в её idempotency namespace и сравнение тела → для новой команды сравнение If-Match с текущей revision → изменение. При replay корректный, но устаревший If-Match не мешает вернуть исходный результат; отсутствие обязательного заголовка всё равно даёт `428`. Невалидный синтаксис заголовка отклоняется по общему API-контракту. Совпавший ключ с другим телом — `409`, без повторного выполнения.

| Метод и путь | Назначение, тело и результат |
| --- | --- |
| `GET /projects/{project_id}/customer-collection-settings` | Owner/admin, `projects:read`; настройки и ETag. Если необходимое согласие не настроено, возвращается состояние `configured: false`, а не фиктивная готовность |
| `PATCH /projects/{project_id}/customer-collection-settings` | Owner/admin, `projects:write`, If-Match, Idempotency-Key. Тело частичное: `{phone_default_region:null|string, consent:{version:string,text:string}}`; version 1–100 символов, plain-text согласия 1–20000 символов. Новая версия сохраняется неизменяемой; тот же version с другим текстом — `409 customer_consent_version_conflict`. Изменение обязательности фиксированных полей отклоняется. `200` с новой ревизией |
| `POST /projects/{project_id}/channels/{channel_id}/customer-contexts` | Только доверенный серверный адаптер сайта с отдельной credential настроенного канала (`X-Chat-Channel-Secret`, штатная проверка хеша секретов), а не браузер покупателя или обычный JWT владельца/оператора. Idempotency-Key, `{external_user_id, external_chat_id}` из серверной сессии посетителя; BFF не принимает эти IDs от произвольного JS. Применяет общий resolver/лимит и возвращает `201 {context_token, expires_at, collection_id}`; не принимает готовность или чужой customer_id. Повтор не создаёт ещё одну карточку |
| `GET /chat/customer-collection` | Только аутентифицированный buyer-контекст собственной карточки: схема, состояние, следующий шаг, безопасное представление согласия и ETag. Не возвращает чужие данные или список клиентов |
| `POST /chat/customer-collection/skip` | Только buyer-контекст собственной карточки; строгое тело `{}`, If-Match и Idempotency-Key обязательны. Возвращает `200` с обычным receipt `status:skipped,next_field:null` и ETag, без контактов. Повтор с тем же ключом возвращает прежний receipt; новый ключ с устаревшей revision — `409`, отсутствие заголовков — `428`, лишние поля — `422`. Уже завершённая форма возвращается как `completed` без отмены согласия. Операция атомарно фиксирует пропуск и durable возобновление; старый контекст не переоткрывает закрытый диалог |
| `POST /chat/customer-collection` | Сайт: `{name, phone, email: null|string, consent: {version, accepted: boolean}}`, If-Match и Idempotency-Key. Вся форма проверяется атомарно; `200` с receipt `{collection_id, status, next_field, revision}` без эха ПДн. При `accepted:false` готовность/согласие не фиксируются: receipt `status:collecting,next_field:consent`, AI не запускается. При валидных полях и `accepted:true` — `completed,next_field:null`. Не принимает project/customer/verification/completion из тела |
| `GET /projects/{project_id}/customers` | `dialogs:read` с указанной выше областью доступа; `cursor`, `limit` 1–100, default 50. `{items, next_cursor}`, порядок `(created_at, id)` убывающий. Без поиска/слияния по ПДн |
| `GET /projects/{project_id}/customers/{customer_id}` | Карточка, разрешённый профиль, identity, состояние сбора/согласия/verification, ETag; `customer_id` здесь — внутренний ID `Customer`. История читается штатным API диалогов с проверкой связи, не новым дублирующим API сообщений |

Buyer-контекст не равен JWT владельца проекта. Для сайта он выдаётся доверенным серверным адаптером чата после привязки посетителя, подписан и ограничен account/project/channel/chat/sender/customer/collection/schema и допустимым поколением обращения; срок — 30 минут. Обновляется без потери черновика после проверки той же привязки. Клиентский JS не выбирает произвольную identity и не использует API создания клиентов. Передавать capability в query string, LLM или логи нельзя. Конкретное подключение сайта выполняется в шаге 3 через доверенный backend Битрикса; один публичный GET не выпускает полномочия.

Credential сайта хранится только на доверенном сервере Битрикса и проверяется для конкретного настроенного website-канала проекта; credential MAX или другого подключения не подходит. Выпуск buyer-контекста не предоставляется владельцу/оператору только на основании его JWT/scopes. В отсутствие интегрированного доверенного адаптера сайт не получает публичный способ самостоятельно выпустить токен или выбрать чужой chat ID.

На сайте браузер обращается к backend Битрикса через свою серверную сессию; BFF хранит `context_token` на сервере и сам предъявляет его Python API. Токен не выдаётся в JS, HTML, ссылке или клиентском storage. Привязка посетителя определяется его серверной сессией, а не присланными customer/chat IDs; cookie защищена Secure/HttpOnly/SameSite, изменяющие запросы BFF защищены от CSRF. Отмена/замена сессии прекращает доступ к её buyer-контексту. Ответ выпуска токена доступен только BFF по HTTPS и не кешируется/не логируется.

На `/chat/*` контекст передаётся как `Authorization: Bearer <context_token>`. Он имеет отдельное назначение `buyer_chat` и разрешает только собственный сбор и просмотр/подтверждение предложения; не принимается служебными `/projects/*` API. Обычный JWT владельца/оператора сам по себе не является покупательским подтверждением. Тип/назначение токена проверяется до применения его project/customer IDs. Idempotency namespace включает тип субъекта и привязку карточки/канала, а не только строку ключа. Ответы с ПДн/контекстом имеют `Cache-Control: no-store`; их тела и Authorization исключены из access/error logs.

Для мессенджеров новый HTTP-загрузчик формы не требуется: аутентифицированное канальное событие и server-owned состояние текущего вопроса вызывают ту же команду валидации/сохранения. Источник ответа, предыдущий вопрос и шаг связываются с событием; повтор delivery не может ответить на следующий вопрос. Согласие и пропуск email — явные действия, привязанные к текущему шагу; текст контакта не воспринимается как системная команда. Для MAX используется проверенный webhook-secret и текущий Inbox/dedup; callback payload не передаётся в LLM как пользовательский текст.

Изменение собственных контактов — явная команда повторного сбора, не новая карточка. После её принятия создаётся новая редакция сбора; прежнее согласие/verification не копируются как доказательство для изменённого контакта. Исторический снимок уже подтверждённой заявки не переписывается. Административный PATCH профиля, произвольные custom fields и ручное выставление completion в этом контракте не предусмотрены.

### Ёмкость карточек и Dancoin

Эффективный лимит проекта: `50 + 50 × оплаченные пакеты`. Пакет стоит ровно `100 Dancoin`, действует бессрочно; одна команда покупает один пакет. Учитываются все сохранённые `Customer`, включая незаполненные; обращения/identity/заявки дополнительно не считаются. Закрытие диалога, смена тарифа и пересчёт entitlement не отменяют приобретённые места. Автоудаления и автопокупки нет. При удалении проекта кошелёк/ledger сохраняют финансовую историю по штатным правилам.

| Метод и путь | Назначение |
| --- | --- |
| `GET /projects/{project_id}/customer-capacity` | `billing:read`, owner/admin. `{used, base_limit:50, purchased_packages, purchased_slots, effective_limit, available_slots, package:{slots:50, price_dancoin:"100", expires_at:null}, revision}`, ETag. Все количества целые, денежная величина — decimal string |
| `POST /projects/{project_id}/customer-capacity/purchases` | `billing:write`, billing-admin, If-Match ёмкости, Idempotency-Key, тело `{}`. Сервер определяет цену и размер пакета. `201` с `{id, slots:50, charged_dancoin:"100", expires_at:null, capacity_revision, effective_limit}`; точный повтор возвращает исходную покупку |

Проверка лимита и создание карточки сериализуются по устойчивой строке проекта/квоты в той же транзакции; COUNT без блокировки существования всех конкурирующих вставок недостаточен. Сначала разрешается известная identity: заполненный лимит не блокирует её карточку/сбор/диалог. При отказе нет новой карточки/identity и AI-задачи. Покупатель получает нейтральное служебное сообщение, оператор/владелец — причину и доступное действие увеличения лимита.

Revision ёмкости увеличивается при покупке и при изменении числа сохранённых карточек в той же транзакции; ETag учитывает и `used`, и купленный лимит. Изменяемая карточка также получает новую revision при изменении её профиля/отображаемого состояния сбора, а не только при операторских действиях.

Покупка использует текущие баланс, правила доступных/зарезервированных средств, долга, grant/purchased и финансовый ledger. Применяется единый порядок блокировок: проект/квота, затем кошелёк аккаунта; две покупки одного аккаунта в разных проектах не должны инвертировать его. Списание и неизменяемая запись купленного пакета коммитятся вместе. Один business reference навсегда относится к одной покупке и проекту; новый transport request ID не создаёт второе списание. TTL HTTP-idempotency 30 дней не отменяет постоянную связь покупки и ledger. После commit инвалидируется/обновляется entitlement cache. Отдельный кошелёк не создаётся; назначение покупки отличимо от расхода на LLM.

### Предложение и подтверждённая заявка

`Lead`/`LeadItem` — уже подтверждённая локальная заявка. Первое сообщение создаёт карточку/диалог, а не неподтверждённый Lead. Подготавливаемое предложение — отдельная минимальная запись `lead_proposals`, не параллельная таблица applications и не pending Lead.

Предложение содержит `id`, `project_id`, `customer_id`, `session_id`, поколение обращения, `revision`, `status`, `need` (1–4000 символов), `items` (0–50), источник и сроки; для товара — `product_id`, `quantity` (decimal, >0, до трёх знаков после запятой), server-owned коммерческий снимок. Для заявки без товаров допускается пустой `items` при заполненной потребности. Цены/наличие/названия подтверждаются PostgreSQL; цена из БЗ или аргумента модели не является authoritative. Внутренний снимок контактов/согласия и контекст подтверждения не возвращаются модели.

Предложение: `pending` → `confirmed | cancelled | expired`; срок подтверждения — 30 минут от последней подготовки. Изменение существенного содержимого создаёт новую ревизию и аннулирует старое действие. Изменение карточки/контактной редакции требует обновить покупательское представление перед новым подтверждением. При закрытии/начале нового обращения старое подтверждение недействительно, даже если `session_id` переиспользован. Для этого штатный generation-marker диалога (`reopen_count`, с обновлением при явной команде нового обращения) связывается с предложением; lease/fence по-прежнему защищают выполнение.

Инструмент `prepare_lead` разрешается только LLM-ноде с соответствующим `allowed_tools` и авторизованным завершённым сбором. Модель передаёт только `{need, items:[{product_id, quantity}]}`; project/customer/session/source определяет runtime. Лимиты, права и состояние проверяет backend. Tool result содержит только `{proposal_id, revision, status, expires_at}` и безопасный коммерческий результат — без ПДн, токенов, секретов и полномочия подтвердить. Покупательское представление и кнопка подтверждения формируются backend вне LLM. Запрос модели не создаёт Lead.

| Метод и путь | Назначение |
| --- | --- |
| `GET /chat/lead-proposals/{proposal_id}` | Buyer-контекст своей карточки и обращения. Представление предложения и ETag; может включать собственные контакты для просмотра покупателем, но не используется как LLM tool result |
| `POST /chat/lead-proposals/{proposal_id}/confirm` | Buyer-контекст, If-Match, Idempotency-Key, `{confirmation_token}`. Сервер проверяет одноразовое действие для конкретных identity, карточки, проекта, обращения, revision, контактной редакции, согласия и срока. `201` с `{lead_id, status:"new"}`; повтор уже принятого того же действия возвращает прежнюю заявку |
| `GET /projects/{project_id}/leads` | `dialogs:read`, owner/admin или оператор в области доступных диалогов. `{items,next_cursor}`, default 50/max 100, `(created_at,id)` убывающе; фильтры `status`, `customer_id`, `session_id` с той же проверкой доступа |
| `GET /projects/{project_id}/leads/{lead_id}` | Разрешённая карточка Lead, товары, source, session/customer, подтверждённый снимок, status, timestamps, ETag. ПДн выдаются только разрешённой роли и не попадают в журналы/AI |
| `PATCH /projects/{project_id}/leads/{lead_id}` | `dialogs:write` в области диалогов, If-Match, Idempotency-Key, `{status}`. Разрешены переходы `new → in_progress|cancelled`, `in_progress → completed|cancelled`. Терминальные статусы не переоткрываются обычным PATCH. `200` с новой revision; служебные поля и подтверждённый снимок не редактируются |

Подтверждение в мессенджере проходит штатный аутентифицированный callback/адаптер как та же команда confirm. Токен генерирует backend, хранится его хеш; он привязан к действию и не принимается от другого отправителя, даже при известном `proposal_id`. Обычное «да», вывод LLM, `customer_confirmed:true` или операторский PATCH не заменяют подтверждение. Повтор того же подтверждения после commit возвращает тот же Lead, а не новую заявку. В одной транзакции создаются Lead/LeadItems, потребляется подтверждение, фиксируются бизнес-idempotency и аудит. После commit заявка сразу читается независимо от отправки ACK покупателю.

`customer_confirmed` и `consent_given` — серверные производные проверенных действий, не входные DTO. Первоначальный покупательский снимок не изменяется операторским статусом. Доставка в CRM/внешние хранилища и резервирование товара отсутствуют; будущий sink подключается после локального commit без изменения правил подтверждения.

### Ошибки и тестовый чат

Новые коды этого контракта (статус проектирования, не список уже доступных ответов):

| HTTP | Код | Значение |
| --- | --- | --- |
| 422 | `validation_error` | Ошибка поля; `details[].field/reason` без эха ПДн. Буквы в телефоне, неверная длина/регион и неверный непустой email отклоняются |
| 409 | `customer_collection_revision_conflict` / `customer_capacity_revision_conflict` / `lead_proposal_revision_conflict` / `lead_revision_conflict` | Устаревший If-Match соответствующего ресурса |
| 409 | `customer_collection_step_conflict` / `customer_collection_not_ready` | Ответ не относится к текущему вопросу либо отсутствует готовность для покупательской операции |
| 409 | `customer_limit_exceeded` | Неизвестной identity нельзя создать новую карточку при заполненной ёмкости; покупательский ответ нейтрален |
| 409 | `lead_proposal_not_pending` / `lead_confirmation_invalid` / `lead_status_transition_invalid` | Устаревшее/просроченное предложение, неверное действие или переход статуса; принятый идемпотентный повтор проверяется раньше |
| 402 | `customer_capacity_insufficient_funds` | Общий billing path не допускает покупку из-за доступного баланса/долга; лимит не меняется |
| 409 | `customer_collection_not_configured` | Нет необходимой конфигурации согласия; никакой фиктивной готовности |
| 422 | `customer_collection_private_chat_required` | Адаптер не может безопасно собрать контакты в персональном контексте |

Ошибки auth, tenant, rate limit, HTTP-idempotency и `PRECONDITION_REQUIRED` сохраняют общие коды/правила API. Подделка подписи buyer-контекста — `401`, валидный контекст другого ресурса — `404`. Нельзя отражать токен/контакты в сообщении ошибки.

Test-chat остаётся авторизованной проверкой сценариев и настроек агента: без сбора контактов, Customer/Identity/Lead, preview формы/заявки и доставки в реальные чаты. Новый покупательский gate применяется по серверному контексту канала, а не через клиентский флаг `skip_form`. Клиентские инструменты с реальными побочными эффектами не доступны тестовой сессии. RAG, источники и обычный billing test-chat сохраняются.

### Минимальные изменения persistence и проверка внедрения

Контракт требует одной project-scoped внутренней связи диалога с Customer, ревизий изменяемых карточки/настроек/предложения/заявки, состояния сбора с происхождением сообщений и доказательством согласия, записи предложения/потребления подтверждения, а также постоянной покупки ёмкости с ссылкой на текущий ledger. Детальная схема и ограничения зафиксированы в `DATA_MODEL_DESIGN.md`, раздел «Часть 10 — шаг 1». Не создаются новые таблицы клиентов/заявок, отдельная CRM и копии ПДн в session variables.

Новые поля/FK вводятся совместимыми миграциями последующих шагов: сначала изолированная схема серверной PostgreSQL, затем серверная БД вместе с готовым production-кодом. Старые `max:...` не преобразуются в UUID, неполные профили не получают фиктивное согласие, исторические leads не становятся доказательством новой команды. **В шаге 1 миграции, API-обработчики и покупки не выполнялись.**

Статус шага 2 от 28.12.2026: реализованы внутренний resolver канальных identity, стабильная связь `DialogSession.customer_record_id` и транзакционный базовый лимит 50 в production Inbox. При переполнении новый клиент не создаётся, используется служебный ответ без AI; чужой sender не перепривязывает чат. Новых HTTP-маршрутов из таблиц выше пока нет. Сбор контактов/gate и платная покупка ёмкости реализуются следующими шагами. Миграция `20270115_customer_identity` проверена в изолированной схеме и применена к серверной PostgreSQL; подробности — раздел шага 2 в `DATA_MODEL_DESIGN.md`.

### Часть 10 — реализация шага 3 (28.12.2026)

Реализованы только `GET/PATCH /projects/{project_id}/customer-collection-settings`,
`POST /projects/{project_id}/channels/{channel_id}/customer-contexts` и
`GET /chat/customer-collection`. Submit формы, запись готового профиля/согласия и
AI gate относятся к шагам 4–5. OpenAPI содержит отдельные типизированные DTO
настроек, контекста и описания формы.

GET настроек возвращает `{configured, revision, schema_version:"contacts-v1",
phone_default_region, consent:null|{version,text,format:"plain_text"}}` и ETag.
Без настроек: `configured:false`, revision 1. PATCH принимает частичный объект
`{phone_default_region:null|"RU", consent:{version:"v1",text:"Текст владельца"}}`.
Версия 1–100 символов, plain-text согласия 1–20000 символов; редакции неизменяемы.
Регион проверяется по поддерживаемым телефонным регионам. Фиксированные поля,
их обязательность и произвольные дополнительные поля PATCH не принимает.
If-Match и Idempotency-Key обязательны. Replay тела возвращает исходный результат
до сравнения revision; If-Match не входит в хеш тела, но проверяется на наличие
и синтаксис даже при replay. Доступ — owner/admin и соответствующие scopes.

Выдача контекста требует отдельной credential конкретного настроенного канала
с `provider=website`, в `X-Chat-Channel-Secret`, и Idempotency-Key. Штатный
`webhook_secret_hash` проверяется существующим механизмом хеширования секретов.
Credential MAX, обычный пользовательский JWT и произвольный customer_id не
подходят. Тело строго `{external_user_id,external_chat_id}`: sender до 255,
chat до 200 символов, без управляющих символов. IDs берутся исключительно из
серверной сессии посетителя Битрикса. Visitor identity имеет namespace подключения;
одинаковые visitor IDs двух подключений не объединяются. Выдача использует общий
resolver/лимит и DialogSession; новая сессия требует активного release, но не
запускает AI. Refresh сам по себе не переоткрывает закрытый диалог.

Ответ: `201 {context_token,expires_at,collection_id}`, `Cache-Control:no-store`.
Bearer подписан штатным RS256/key ring, имеет отдельные `typ/purpose=buyer_chat`
и audience `<JWT_AUDIENCE>:buyer_chat`, TTL 30 минут. Он ограничен account,
project, channel, sender, chat, identity, customer, collection, schema revision,
session и reopen_count. Обычная авторизация `/projects/*` такой токен не принимает.
Nonce и expiry проверяются также в БД. Новый ключ команды выдачи обновляет
capability и отзывает предыдущую; тот же Idempotency-Key возвращает исходную
capability и не продлевает её срок. В idempotency receipt сохраняются привязки
и expiry, а не подписанный bearer. Короткий срок доступа не удаляет черновик.

GET формы требует `Authorization: Bearer <context_token>` и возвращает
`{collection_id,status,next_field,revision,schema,question,actions}`, ETag и
no-store. `schema` содержит только name (обязательно, 1–160), phone (обязательно,
вход до 64), email (необязательно, до 254, `skip_action:"skip"`,
`skip_label:"Пропустить"`), регион и plain-text согласие.
`next_field` — name/phone/email/consent/null; вопрос формируется без LLM.
На любом pending/collecting шаге `actions` содержит
`{action:"skip_form",label:"Продолжить без контактов"}`; для email дополнительно
доступно `{action:"skip",label:"Пропустить"}`. При completed/skipped `actions=[]`,
`next_field=null`, `question=null`. Skip_form вызывает отдельный
`POST /chat/customer-collection/skip` с телом `{}` и текущими If-Match/Idempotency-Key;
email skip пропускает только поле email. Принятые значения,
профиль, служебные ID и настройки провайдера в описание не входят. GET не
создаёт карточки/черновики и не вызывает AI. Нужен свежий контекст после смены
revision незавершённой формы либо поколения диалога. Смена schema revision
увеличивает также revision незавершённого сбора, сохраняя принятые значения.

Ошибки: `invalid_channel_credential`/`invalid_buyer_context` (401),
`project_unavailable` (403), `customer_collection_not_configured`,
`customer_collection_schema_changed`, `customer_identity_mismatch`,
`customer_dialog_unavailable`, `customer_dialog_busy`, `customer_limit_exceeded`,
`customer_collection_settings_revision_conflict`, `customer_consent_version_conflict`
(409); общие PRECONDITION_REQUIRED (428), validation_error (422) и
idempotency_conflict (409). Ошибки этого контура также имеют no-store.

#### Подключение Битрикса

В репозитории отсутствуют исходники фронта/BFF Битрикса и подключённый website-канал.
Реализован Python-контракт доверенного адаптера; реальный интерфейс Битрикса не
объявляется проверенным. Нужен заранее настроенный website Channel с отдельной
credential; API выдачи не создаёт и не подключает каналы.

BFF хранит credential только на сервере, получает sender/chat из собственной
аутентифицированной сессии посетителя и вызывает customer-contexts. Браузер не
передаёт в BFF project/customer/sender/chat IDs для выбора произвольной карточки.
BFF хранит capability на сервере и проксирует GET формы с Authorization либо
передаёт capability только в памяти доверенного фронта; исключает её из URL,
логов и аналитики. Форму строят по `schema.fields`; юридический текст выводят как
текст (textContent/экранирование), не как HTML. Для будущего submit сохраняют ETag
и используют If-Match; submit появится в шаге 4. После истечения capability BFF
повторно проверяет серверную привязку и выпускает контекст с новым ключом.
MAX не переводится на внешнюю ссылку: вопросы/пропуск подготовлены как backend
описание, а приём ответов и интеграция с Inbox относятся к шагам 4–5.

### Часть 10 — шаг 4. Сохранение формы и согласия (29.12.2026)

Добавлен `POST /api/v1/chat/customer-collection` с отдельной buyer-авторизацией
из шага 3. Тело строго `{name,phone,email,consent:{version,accepted}}`; email
присутствует как строка или null. Поля project/customer/verification/completion,
время и источник согласия из тела не принимаются. Требуются quoted If-Match
текущей revision сбора и Idempotency-Key. Ответ 200 — только
`{collection_id,status,next_field,revision}`, ETag и Cache-Control:no-store.

Порядок: проверка подписи/назначения, привязок buyer и доступности проекта,
обязательных заголовков, точного идемпотентного повтора, затем текущей revision
и значений. Replay того же тела возвращает прежний receipt, включая старую
revision; If-Match всё равно обязателен и должен быть синтаксически корректным.
Другое тело при том же ключе — 409 idempotency_conflict; новая команда со старой
revision — 409 customer_collection_revision_conflict. Отказанные валидацией
website-запросы не изменяют ни профиль, ни черновик. Ошибка поля — 422
validation_error с details.field/reason, без исходных значений.

Общие валидаторы сайта и обработчика сообщений находятся в customer_service:
имя trim, 1–160 Unicode-символов, без управляющих/суррогатных символов; телефон
сначала проверяется на ASCII-цифры/начальный плюс/пробелы/скобки/дефис, затем
phonenumbers проверяет реальный номер и нормализует в E.164. Национальный ввод
разрешён только при явном регионе; международный плюс не требует региона.
Непустой email целиком проверяет email-validator, с нормализацией домена/IDN
и сохранением регистра локальной части. DNS, отправка писем и внешние CRM
не вызываются. Для сайта null/пустой после trim email означает отсутствие адреса.

С accepted:false и валидными полями сохраняется только черновик: collecting,
next_field:consent. С accepted:true и верной неизменяемой редакцией согласия
профиль, факт согласия, completed и указатель готовности записываются одной
транзакцией. Черновая копия контактов очищается. Дополнительный submit завершённой
формы с теми же нормализованными значениями не создаёт второе согласие и аудит;
смена значений завершённого сбора возвращает 409 customer_collection_step_conflict.
Для явного изменения данных требуется отдельная новая редакция сбора.

Готовность относится к карточке/identity и сохраняется при reopen. Поздний submit
валидного контекста может сохранить форму в закрытом диалоге, не переоткрывая его
и не запуская AI. Новая форма не повышает verification_status до verified;
неподходящее старое подтверждение изменённого контакта снимается. Редакция формы
хранит регион нормализации, поэтому новая настройка региона не меняет смысл уже
принятого телефона/согласия.

Для MAX подготовлены внутренние `prepare_customer_collection_question` и
`accept_customer_collection_answer`, без дополнительного публичного HTTP API.
Ответ принимается только из реального Inbox, для связанного проекта/канала,
sender/chat, карточки и серверного ChatMessage с source:customer_collection,
collection_id, field, revision и dialog_generation. Поступившее событие получает
устойчивую ссылку на исходный вопрос. Повтор события возвращает старый receipt,
а не применяется к следующему полю; неверное значение сохраняет остальные ответы.

Пустой email в чате не является пропуском: нужно отдельное callback-действие skip
с payload серверного вопроса. Согласие также принимается/отклоняется отдельным
callback текущего вопроса; произвольные сообщения «да», «skip» и поддельные
callback payload не являются согласием/пропуском. Вопросы/ошибки формируются без LLM.
Фактическое включение этого обработчика перед AI, отправка вопросов и durable
возобновление диалога относятся к шагу 5. Этот шаг не заявляет готовность интерфейса
Битрикса или полного production-процесса мессенджера.

Новая зависимость: email-validator (точная версия закреплена uv.lock). Перед
перезапуском серверных сервисов после git pull обязательно выполнить:
`uv sync --frozen --no-dev --python /usr/bin/python3.12` из `/opt/ai_manager`.

### Часть 10, шаг 5: обязательный серверный gate и возобновление Inbox

В production-пути `process_inbound_event` готовность карточки и канальной identity проверяется до загрузки истории, создания scenario runtime, retrieval/embeddings и LLM/billing admission. Пока форма не готова, worker завершает своё задание успешно: исходный запрос остаётся в Inbox со статусом `waiting_customer`. Ожидание пользователя не является ошибкой задания и не расходует retry. Неконфигурированное согласие также не разрешает AI; MAX получает служебное сообщение.

Сайт использует выданный backend-контекст и штатную форму `GET/POST /chat/customer-collection`. Входящий сайт использует транспортный `customer_id=website:<identity_id>` и тот же `external_chat_id`, для которых ранее выдан контекст. Worker принимает только существующую website identity, уже связанную с этой сессией и карточкой; произвольный visitor ID не создаёт ещё одну карточку через Inbox. MAX использует служебные вопросы и непрозрачные callback-кнопки пропуска email/согласия. Ответ связывается с вопросом, существовавшим к моменту приёма события. Сообщения, принятые до первого вопроса, остаются исходными запросами; параллельные ответы не перескакивают через вопросы.

Завершение формы и постановка `customer-resume:<inbox_id>:<generation>:<cursor_version>` выполняются в одной транзакции. Это отдельное durable-задание `process_inbound_event` в штатной очереди `inbound_dialog`, поскольку первоначальное `inbox:<id>` уже успешно завершилось при переходе к ожиданию. Возобновляется прежнее событие и прежняя карточка, без нового входящего сообщения. Несколько ожидающих запросов обрабатываются по `(received_at, id)`: следующее задание создаётся при коммите предыдущего ответа. Повтор submit/задания не создаёт ещё одного turn.

Внутренние метаданные Inbox `customer_pending`, `customer_cursor`, `customer_collection` назначает только backend; ingress удаляет одноимённые внешние поля. Курсор связывает исходные запросы с сессией, карточкой, поколением открытия, release и версией активного контекста. Только успешно закоммиченный ожидающий turn продвигает этот курсор. Worker повторно проверяет контекст до открытия сессии и перед коммитом результата; устаревшее событие получает `ignored`, не переоткрывает закрытый диалог. Outbox также проверяет поколение/release и курсор отложенного ответа, а для вопросов — актуальность шага формы. Поздний submit может сохранить профиль, но не возобновляет закрытое обращение.

Ответы сбора не записываются как обычные пользовательские сообщения. После обработки их текст удаляется из Inbox: каноническое значение находится в черновике/профиле, в событии остаётся техническая привязка. Служебные вопросы исключаются из AI-истории по `content.source=customer_collection`. Завершённая карточка проходит gate после переоткрытия без новой формы. Заполнение, согласие и verification остаются отдельными фактами; сбор не устанавливает `verified`.

Gate не затрагивает административную индексацию БЗ/прайсов, операторские записи и test-chat. Общие provider/billing интерфейсы не меняются. Новых URL, таблиц и миграций на шаге 5 нет.

Дополнение к порядку возобновления: исходное событие, чьё первоначальное задание задержано/retrying и ещё не дошло до gate, также учитывается перед более поздним вводом. Для MAX это необработанные сообщения, принятые до первого служебного вопроса данного поколения; для сайта поля формы идут через отдельный submit, поэтому его Inbox содержит обычный ввод. Новое resume-задание будит такое событие сразу, независимо от backoff первоначального задания. Технический root курсора может принадлежать более позднему событию, первым дошедшему до worker; порядок ответа определяется `(received_at, id)`. Версия курсора в ключе позволяет продолжить очередь после собственного закоммиченного turn. Граница предыдущего закрытия читается из существующего `dialog.session_reopened` DomainEvent: старое необработанное сообщение не становится вводом нового обращения после reopen.


### Часть 10: пропуск формы в любом канале (уточнение 30.12.2026)

«Пропустить форму» и «Продолжить без контактов» — точные команды общего Inbox (trim + casefold), а не действия только MAX. Они принимаются в любом аутентифицированном канале, включая сайт, до первого вопроса или во время сбора. Для команды не требуется inline-клавиатура или callback конкретного вендора. Возобновляется исходный ожидающий запрос; сама команда и ответы сбора не становятся AI-вводом. Для сайта остаётся также отдельный POST /chat/customer-collection/skip.

Контракт нормализованного отправителя: customer_id = <provider>:<opaque_external_user_id>, provider совпадает с Channel.provider; opaque ID не обязан быть числом и может содержать дополнительные двоеточия. Для website сохраняется историческое website:<issued_identity_id> с обязательным серверным buyer-контекстом. Исторические MAX и website идентификаторы не меняются. Текстовый skip не требует MAX-формата chat ID и не требует личного чата: он не собирает контакты. Сбор самих ПДн остаётся доступен только в личном контексте (для нормализованных чатов <provider>:dialog:<opaque_id>); неизвестный/публичный scope получает безопасный текстовый вариант пропуска без запроса ПДн.

Общие действия служебного ответа хранятся в Outbox.payload.actions как [{id,label,payload}], где payload — серверный nonce действия. Формат клавиатуры конкретного мессенджера создаёт его ChannelSender. Адаптер объявляет supports_actions=True, если умеет переводить эти действия в свои кнопки; иначе ChannelSenderRegistry убирает actions, сохраняя текст с командой. MAX преобразует их в inline_keyboard только внутри MaxChannelSender. Контракт ChannelSender.send и общий provider/billing interface не меняются. Новые коннекторы используют тот же skip backend без отдельных правил для каждого вендора.

Callback определяется каноническим event_type=callback и проверяемым nonce текущего серверного вопроса; сырой update_type вендора не обязан быть MAX message_callback. В текстовых каналах пропуск email — точная команда «Пропустить email» на текущем шаге email; согласие — «Согласен» / «Не согласен» только на текущем шаге consent с конкретной редакцией согласия. Решения принимает backend без LLM, с прежними проверками identity, revision и поколения диалога.


### Часть 10 — шаг 7. Карточки, история и покупка мест (31.12.2026)

Все пути ниже имеют префикс `/api/v1`. DTO опубликованы в OpenAPI. Ответы клиентского раздела имеют `Cache-Control: no-store`.

| Чтение | Контракт |
|---|---|
| `GET /projects/{project_id}/customers` | `{items,next_cursor}`; карточки с первого обращения, без требования Lead. `limit=50` (1–100), `cursor`, `channel_id`, `channel_type`, `collection_status=pending/collecting/completed/skipped`, `since/until` (created_at, ISO8601 с часовым поясом). Порядок created_at/id DESC. |
| `GET /projects/{project_id}/customers/{customer_id}` | `CustomerCardRead`, ETag revision карточки. Контакты/каналы, независимые состояния сбора/согласия/verification, сводка, подготовленные итоги, число доступных диалогов/заявок, ссылки на штатные списки. |
| `GET /projects/{project_id}/leads` | `{items,next_cursor}`; limit/cursor, customer_id, session_id, status=new/in_progress/completed/cancelled; created_at/id DESC. |
| `GET /projects/{project_id}/leads/{lead_id}` | Состояние, revision/ETag, customer/session, позиции с безопасным бизнес-снимком. Произвольный request_data и контактные поля снимков не выдаются. |
| `GET /projects/{project_id}/dialogs?customer_record_id={customer_uuid}` | Дополнительный фильтр существующего списка диалогов, включая закрытые. Новый customer_record_id является UUID карточки; прежний customer_id остаётся канальным транспортным идентификатором. |
| `GET /dialogs/{dialog_id}/messages` | Существующая постраничная полная сохранённая история. Отдельного API сообщений карточки нет. Даты, role, content и delivery_status берутся из БД, канал — из диалога. Усечение AI-контекста не сокращает этот ответ. |

Чтение требует `dialogs:read` и действующего доступа account → project → customer/dialog. Owner/admin видят весь проект своего аккаунта. Operator видит только назначенные ему диалоги при активных membership и project-operator membership; карточки, identities, счётчики и заявки ограничиваются этой областью. `projects:read/write` и права кошелька ему не предоставляются.

Для контактов введён узкий scope `customers:contacts:read` (доступен owner/admin/operator в пределах их области). Без него profile=null, display_name=null, contacts_visible=false, внешний идентификатор скрыт. Минимальный список содержит UUID, project_id, разрешённое display_name, типы каналов, счётчики, даты и признак видимости контактов; телефон/email в списке отсутствуют. JWT buyer_chat не является административным токеном и не открывает эти API. Данные принятых промежуточных ответов сбора, context nonce и bearer-контекст в карточке не выдаются.

Сводка `CustomerBusinessSummaryRead` содержит раздельные массивы needs, additional_questions, shown_options, selections, confirmed_results. Для факта предусмотрены need_id, origin=buyer/ai/confirmation, текст, параметры и ссылки source_messages (session_id/message_id), source_options. Запись/обновление потребностей и выдача prepared_results реализованы на шаге 8; на шаге 9 добавлены состояние подтверждения, ссылка на созданный Lead и confirmed_results из сохранённого доверенного подтверждения. При отсутствии фактов массивы пусты: GET ничего не генерирует и не выводит выбор из случайного сообщения. Исторический Lead с customer_confirmed=true возвращает confirmation_source=stored_flag: это прежний сохранённый флаг, а не выдуманное доказательство нажатия кнопки или подтверждения новой версии итога.

**Контракт внешнего интерфейса Битрикса.** Раздел «Заявки» строит список из customers, полную карточку из CustomerCardRead. В карточке три независимых блока: (1) профиль/каналы/согласие/verification; (2) сводка по потребностям с происхождением фактов; (3) диалоги и вся история через имеющиеся endpoints. Подготовленные итоги и подтверждённые заявки показываются отдельно. Пустая сводка/отсутствие Lead не скрывают клиента; отсутствующий ответ модели нельзя дорисовывать генерацией. Контакты получаются административным backend Битрикса с правами пользователя и не пересылаются в LLM.

Виджет покупателя в будущем получает серверный итог с proposal_id, revision, статусом и сроком действия (шаги 9–10), показывает его plain-text содержимое и серверное действие подтверждения текущей версии. Где канал поддерживает действия, адаптер отображает кнопки; одновременно существует текстовый ответ «Да»/«Нет». Текст подтверждения привязан backend к единственному действующему итогу, стороннее сообщение не считается согласием. Битрикс не выставляет customer_confirmed/completion/verification и не создаёт Lead административным boolean. Этот абзац фиксирует интеграционный контракт следующих шагов; готового виджета и проверки реального UI в backend-репозитории нет.

**Дополнительные места.** `GET /projects/{project_id}/customer-capacity` требует billing:read и owner/admin; возвращает used, base_limit=50, purchased_packages, purchased_slots, effective_limit, available_slots, package={slots:50,price_dancoin:"100",expires_at:null}, revision и ETag. used — число сохранённых карточек проекта; закрытие чата не освобождает место. Account entitlements содержат базовые 50, постоянные покупки считаются отдельно для конкретного проекта.

`POST /projects/{project_id}/customer-capacity/purchases` требует billing:write и owner/admin, If-Match текущего ETag и Idempotency-Key. Строгое тело `{}`: цену и slots прислать нельзя (422). Ответ 201: {id,slots:50,charged_dancoin:"100",expires_at:null,capacity_revision,effective_limit}, ETag capacity_revision. Авторизация и принадлежность проекта проверяются до обработки командных заголовков. Отсутствие заголовка — 428; устаревшая revision — 409 customer_capacity_revision_conflict; изменённое тело с прежним ключом — 409 idempotency_conflict (неизвестные поля HTTP-тела отдельно запрещены схемой); недостаток свободных средств/долг — 402 customer_capacity_insufficient_funds.

Блокировки project → wallet, списание штатным spend_dancoin с purpose=customer_capacity_purchase, постоянная запись пакета и аудит атомарны. Сохраняются уникальные бизнес-ссылка/ledger ID и hash ключа/тела. Повтор возвращает исходную квитанцию даже с прежним If-Match и после очистки HTTP-idempotency cache, без второго списания. Для следующего пакета нужны новый ключ и актуальный If-Match. Пакеты не истекают. Из available balance исключаются резервы, действуют существующие правила долга и порядка списания grant/purchased. Новый пакет доступен сразу после commit; доступный баланс entitlements читается актуально даже при ещё свежем кэше тарифных прав. Аудит и финансовая история содержат идентификаторы и суммы без контактов.


Уточнение проекций шага 7: состояние каждого сбора содержит session_id и dialog_generation; оператору не выдаются сборы из неназначенных диалогов даже при общей identity. В штатной истории сообщений содержимое source=customer_collection заменяется служебной заглушкой, если нет customers:contacts:read. При наличии права сохраняется предусмотренный доступ оператора/владельца к истории; ни одна из этих проекций не передаётся модели. prepared_results — отдельный контракт: id/revision/status/session_id/expires_at, need (до 4000), items (до 50 server-owned коммерческих снимков), lead_id после подтверждения. Подключение записей и действительных buyer-действий остаётся задачей следующих шагов.

### Часть 10 — шаг 8. Потребности и подготовленный итог (31.12.2026)

Дополнение к шагу 7: `CustomerCardRead.summary` теперь заполняется сохранёнными фактами живого диалога, `prepared_results` — подготовленными итогами. GET не обращается к модели. Потребности имеют UUID/revision, параметры, состояние и ссылки на сообщения. Отдельно выдаются вопросы, доставленные варианты и выбор покупателя; AI-рекомендация не считается выбором. Область чтения остаётся account → project → разрешённые customer/dialog. Полная хронология читается существующим API сообщений.

В существующей LLM-ноде разрешается инструмент `prepare_lead`. Вход — строго `{need: string(1..4000), items?: [{product_id: UUID, quantity: decimal-string}]}`; максимум 50 позиций, положительное количество, не более трёх десятичных знаков. Для услуги без каталожной позиции допустим пустой `items`. Защищённые/неизвестные аргументы, включая `customer_confirmed`, отклоняются. Привязки и контакты задаёт только сервер. Инструмент доступен в разрешённой ноде настоящего покупательского диалога при заполненной форме; пропуск формы разрешает консультацию, но не подготовку заявки.

Tool result содержит только `proposal_id/revision/status/expires_at` либо безопасную причину недоступности. Значения формы, приватный снимок, capability и канальные действия модель не получает. Вызов только подготавливает изменения текущего хода; потребность, предложение, сообщения и Outbox сохраняются одной транзакцией с курсором Inbox. Повтор идентичного актуального итога возвращает прежние ID/revision без второго вопроса.

Опциональный `business_update` структурированного ответа LLM: `new_need`, `need`, `question_topics`, `offered_product_ids` (до пяти UUID из фактических результатов разрешённых инструментов). Бизнес-параметры остаются в `extracted_values`, ограниченном `extraction_schema`. Модель не задаёт выбор или подтверждение. Сервер сопоставляет однозначный ответ «второй» с последним доставленным списком при тех же параметрах потребности. Коммерческие значения берутся из PostgreSQL; список и итог отображаются сервером, неизвестные цена/наличие/свободное время обозначаются как требующие уточнения.

`GET /api/v1/chat/lead-proposals/{proposal_id}` — защищённый buyer_chat-контекст существующей формы, только текущие project/customer/identity/session/channel/generation. Ответ `BuyerLeadProposalRead`: `proposal_id, revision, status, need, items, parameters, expires_at, question, actions`; ETag и `Cache-Control: no-store`. Чужой/устаревший контекст — 404. Истёкший итог имеет status=expired и пустые действия. Этот токен не открывает административный список клиентов.

Backend сохраняет полный текст показанного итога и вопроса «Создать заявку с этими данными? Ответьте отдельным сообщением “Да” или “Нет”…». Для каналов с callback — два общих действия `confirm/reject`, подписи «Подтвердить заявку» / «Отказаться», payload `lc:<opaque-token>` / `lr:<opaque-token>` менее 64 байт. Текстовый путь предусмотрен тем же вопросом во всех каналах. Outbox хранит только ID/revision; capability добавляется при доставке после повторной проверки контекста. Внешний виджет Битрикса рисует `question/items/parameters/actions`; его исходников и проверки реального UI здесь нет.

Один pending-итог на session/generation, TTL 30 минут. Существенное изменение создаёт новую ревизию и capability; закрытие/переоткрытие, смена параметров или контактной revision делают старое действие неактуальным. Серверные списки/итоги/вопросы исключены из AI-истории; допустимый бизнес-контекст передаётся отдельно, без контактов и старых коммерческих снимков.

Граница этапов: шаг 8 выдаёт pending-итог и оба способа ответа. Шаг 9 реализует потребление подтверждения/отказа, обработку «Да»/«Нет» и создание `Lead/LeadItem`. Callback-capability очищается из входящего текста и обрабатывается доверенным consumer без AI-вызова. Конец сценария, outcome, извлечение и submit формы не создают Lead.

### Часть 10 — шаг 9. Доверенное подтверждение заявки (02.01.2027)

Кнопка и отдельное текстовое сообщение потребляют одно предложение через общую серверную операцию. Канальный вход — аутентифицированный штатный Inbox. Принимаются только целые «Да»/«Нет» после удаления краевых пробелов и casefold; пунктуация, «Да, но…», «Не знаю», вопросы и пересланное «Да» не подтверждают заявку. Другой текст приостанавливает активный запрос и проходит обычный сценарий после gate контактов. Повторный prepare после уточнения выдаёт новый вопрос/revision/capability даже при том же составе. Одновременный самостоятельный вопрос о доставке не является вопросом создания заявки.

Проверяются project/customer/identity/channel/session/generation, действующий release, конкретная revision, TTL и серверные сведения о показе. Текст связывается с текущим выделенным вопросом, а не с присланным proposal_id/ожидающим флагом. Сравниваются Inbox.received_at и время вопроса/доставки; учитывается доступный reply-to. Более ранний ввод не подтверждает более поздний вопрос. Старый callback не переоткрывает закрытый диалог и не действует в новом поколении того же session_id. Callback требует актуального непрозрачного capability; его наличие может доказать получение финальной кнопки при ещё не записанном канальном ACK, но не заменяет доставку предыдущих частей итога.

Для MAX нормализуется message.link.message.mid при link.type=reply; callback привязывается к message.body.mid. Forward не считается самостоятельным согласием. Формат reply-link сверён с [объектом Message MAX](https://dev.max.ru/docs-api/objects/Message/). Остальные каналы используют те же нормализованные поля и общий consumer; новые коннекторы не добавляются.

Сайт использует действующий buyer_chat JWT; все пути с префиксом /api/v1:
- GET /chat/lead-proposals/{proposal_id} дополнительно возвращает confirmation_state=awaiting_presentation/active/suspended/consumed/expired и lead_id. suspended остаётся pending, но actions пуст; истёкший/неактуальный контекст не становится активным от GET.
- POST /chat/lead-proposals/{proposal_id}/presentations — подтверждение получения полного серверного представления виджетом. Строгое тело {payload}, значение — полученный opaque action payload. Нужны If-Match текущей revision и Idempotency-Key. Виджет вызывает команду после отображения полного итога и до отправки текстового ответа. Это техническая квитанция показа, она не создаёт Lead, не подтверждает контакт и не заменяет согласие.
- POST /chat/lead-proposals/{proposal_id}/actions — та же строгая форма {payload}; lc:... означает confirm, lr:... — reject. Привязки/состав/цена в теле запрещены. Auth и собственный контекст проверяются до командных заголовков. Отсутствие заголовков — 428; устаревшая revision, чужое/приостановленное действие или занятый/неактуальный контекст — 409; чужой UUID — 404; изменённое тело с прежним ключом — 409 idempotency_conflict.

Команды возвращают BuyerLeadActionReceipt: proposal_id, revision, status, lead_id, reason; ETag и Cache-Control: no-store. HTTP 200 confirmed означает локальный commit Lead, cancelled — отказ без закрытия чата. pending с reason=lead_conditions_changed означает новый показ условий, а не принятие старого «Да». expired с причиной означает, что требуется подготовить актуальный итог. Формальная идемпотентность HTTP дополняется бизнес-уникальностью по предложению: новый ключ/transport ID или гонка кнопки с текстом не создают второй Lead.

Перед фиксацией блокируются авторитетные строки каталога и повторно читаются условия. Их изменение перевыпускает итог и вопрос; исходный ответ заявку не создаёт. Недоступная позиция/согласие/изменившиеся контакты не принимаются как прежний итог. «Нет» отменяет предложение и сохраняет карточку и диалог.

Lead/LeadItem, потребление действия, неизменяемые снимки, аудит, служебная история и Outbox сохраняются одной транзакцией. После commit Lead сразу читается существующим API. Сбой канального ACK не откатывает Lead; повтор возвращает тот же ID. История ответов подтверждения и служебных ACK исключена из AI-проекций. В runtime сохраняется защищённый серверный результат; явная safe business projection local_confirmation сообщает о уже совершённом commit без контактов. Дальнейший реальный ввод продолжает штатный сценарий с этим фактом, без платного вызова только ради ожидания/ACK.

CustomerLeadRead добавляет confirmation_source=button/text (для исторических флагов сохраняется stored_flag) и confirmation_proof: исходные условия, текст/ID вопроса, внутренние ссылки на ответ, identity/channel, revision/generation, способ и серверные времена. Приватный buyer_snapshot в этот ответ не входит. Карточка заполняет summary.confirmed_results и ссылки prepared_results.lead_id. Существующие account/project/dialog права чтения сохраняются.

prepare_lead получает необязательный new_need=false. Для подготовки отдельной новой потребности в том же ходе new_need=true устанавливается до tool call; финальный business_update не создаёт вторую потребность. Повтор подготовки уже подтверждённого неизменённого результата сообщает confirmed и не создаёт новое предложение. Модельный outcome/End и административные данные не становятся подтверждением покупателя.

Контракт внешнего frontend Битрикса описан здесь; его реализация и реальный UI в backend-репозитории не проверяются. Локальная заявка остаётся запросом: оплаты, отгрузки, бронирования, CRM remote IDs и отдельных CRM-очередей на этом шаге нет.


## Часть 10 — шаг 10. Локальная обработка заявок

Дата: 02.01.2027. Существующие GET списка и карточки заявок дополнены PATCH `/projects/{project_id}/leads/{lead_id}`. Тело строго `{"status":"in_progress"}`: другие поля запрещены. Используются существующие Lead.revision и ETag, новые версии или параллельные API чтения не создаются.

Доступ: `dialogs:read` для GET, `dialogs:write` для PATCH. Owner/admin работают в своём аккаунте/проекте; оператор — только в области назначенных диалогов при действующих membership и project-operator membership. Общие `projects:read/write` оператору не выдаются. Недостаточный scope даёт 403; недоступная/чужая заявка или проект — 404. При корректном теле доступ к ресурсу проверяется до обязательных заголовков, включая повтор команды по ключу.

PATCH требует `If-Match: "<revision>"` и `Idempotency-Key`: отсутствие — 428, неверный формат — 422. Переходы: new → in_progress|cancelled; in_progress → completed|cancelled. Другие переходы дают 409 `lead_status_transition_conflict`; неизвестный статус — 422. Устаревшая revision нового запроса — 409 `lead_revision_conflict`. Повтор текущего статуса при актуальной revision — 200 без изменения revision и без дополнительного аудита. Терминальные статусы не переоткрываются.

Ответ PATCH — CustomerLeadRead с ETag и Cache-Control: no-store. Изменение статуса под блокировкой Lead, увеличение revision, аудит и сохранение идемпотентного результата выполняются в одной транзакции. Повтор той же команды возвращает первоначальный результат и ETag, даже если позже выполнена другая команда; клиент сверяет актуальное состояние отдельным GET. Изменённое тело с прежним ключом — 409. Namespace ключа учитывает аккаунт, автора, проект и заявку; используется штатный срок хранения идемпотентности. При повторе заново проверяется действующее право доступа.

GET/PATCH выдают дополнительные поля: proposal_id, need_id, channel_id, customer_url, messages_url и status_history. customer_url ведёт к существующей карточке со сводкой интересов; messages_url — к штатной полной истории сообщений. Подготовленные итоги/ещё не подтверждённые интересы остаются в карточке, подтверждённый результат и ссылки на вопрос/ответ — в confirmation_proof заявки. Выбранные позиции — items с сохранённым снимком. Для исторических записей без доказательства подтверждения отсутствующие связи не выдумываются; прежний stored_flag не превращается в button/text.

status_history содержит id, revision, from_status, to_status, actor_id, actor_role, origin=staff и created_at. Это реально сохранённые события штатного AuditLog, отсортированные по revision; его срок хранения задаёт activity_retention_days (по умолчанию 30 дней). Отсутствующие события не восстанавливаются генерацией или предположениями. Покупательский снимок и доказательство подтверждения хранятся независимо от срока хранения технического аудита.

PATCH не меняет подтверждения, согласие, verification, project/customer/session/proposal, позиции, покупательский снимок или источник подтверждения. Изменение карточки, интересов или прайса не переписывает историческую заявку. Полные request_data и buyer_snapshot не выдаются; контакты доступны через карточку по узким правам. Аудит содержит только старый/новый статус, revision, роль и технические ID автора/заявки. Данные API не передаются модели.

status отражает исключительно локальную обработку заявки. completed/cancelled не обозначают оплату, отгрузку, внешнюю запись или её отмену. Внешние состояния, remote IDs и CRM-заглушки не добавлены. Внешний frontend Битрикса должен учитывать If-Match/идемпотентность и разделять интерес, подтверждение покупателя и локальную обработку. Проверки backend не являются проверкой его реального интерфейса.
