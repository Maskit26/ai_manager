# Прайсы: контракт интеграции с 1С-Битрикс

Статус: контракт реализованного Python API Части 7, шаг 9. Интерфейс и PHP-код находятся в отдельном репозитории Битрикса. Прохождение файлов через реальный PHP/nginx проверяется при интеграции, а не считается выполненным этим документом.

Все пути /uploads в этом документе имеют общий префикс /api/v1/projects/{project_id}; префикс /catalog к ним не добавляется. POST /uploads принимает purpose=catalog, import_id текущего импорта, file_key и content_type. Байты любых будущих типов файлов передаются тем же общим приёмником.

## 1. Граница браузера, Битрикса и Python API

Браузер → backend Битрикса (BFF) → Python API `/api/v1`. Браузер показывает один мастер загрузки; последовательность технических запросов выполняет компонент интеграции автоматически. Пользователь выбирает файл, mapping и режим импорта, проверяет отчёт и подтверждает применение. Отдельных кнопок «создать upload», «отправить часть» и «complete» не требуется.

BFF проверяет пользовательскую сессию, CSRF для изменений и принадлежность выбранного проекта пользователю. Далее он использует действующую выдачу JWT платформы и `Authorization: Bearer <access-token>`. Python повторно проверяет principal, membership, scopes и project access. BFF не подписывает собственные access JWT и не использует account_id из браузерного body как доверенный tenant scope. Issuer/exchange — по разделу 3 [API_CONTRACT](API_CONTRACT.md).

| Действие | Требования Python API |
|---|---|
| Просмотр прайсов, импортов, upload и их операций | Owner/admin: `projects:read`; operator: `dialogs:read` и активное назначение в проекте |
| Изменение источника/TTL, upload, импорт | Owner/admin: `projects:write`, действующий configuration entitlement; для импорта также catalog_import entitlement |
| Просмотр embedding-настройки и поколений | Owner/admin: `projects:read` |
| Смена модели, оценка и запуск reindex | Owner/admin: `projects:write`; платное исполнение дополнительно проверяет llm_call entitlement/баланс |
| Список embedding-моделей `/llm/models?capability=embeddings` | `billing:read` |

Оператор не получает право конфигурировать каталог. Для платных поисковых операций оператор читает только собственные задания; owner/admin читает операции доступного проекта. Для catalog upload/import/indexing polling отдельный `dialogs:read` владельцу не нужен.

BFF хранит токены и межсерверные credentials на сервере. Ключи Meilisearch, URL индекса и embedding vectors не передаются браузеру. Поиск выполняется через Python API. Тексты товара/preview/ошибок отображаются как текст с экранированием, а не исполняемый HTML. URL/изображения из прайсов не являются командой BFF скачивать произвольный ресурс.

## 2. Загрузка экрана и ревизии

При открытии экрана запросить `/projects/{project_id}/catalog/limits`, `/catalog/source`, `/catalog/settings`, `/agent/embedding-settings`, `/catalog/imports` и при необходимости `/catalog/generations`. Сокращённые пути относительны `/projects/{project_id}`, общий префикс — `/api/v1`. Актуальная машиночитаемая схема — `/openapi.json`, интерактивное описание — `/docs`. Ревизии хранить раздельно:

| Ресурс с ETag | Где прочитать | Для каких команд использовать If-Match |
|---|---|---|
| Источник (`SourceRead.revision`) | `GET /catalog/source` | `PUT /catalog/source`; также body.source_revision при создании импорта и mapping |
| Настройки свежести (`CatalogSettingsRead.revision`) | `GET /catalog/settings` | `PATCH /catalog/settings` |
| Импорт (`ImportRead.revision`) | `GET /catalog/imports/{import_id}` | Создание upload-сессии, mapping, preview, start, finalize и cancel импорта |
| Upload (`UploadRead.revision`) | `GET /uploads/{upload_id}` | `POST /uploads/{upload_id}/complete` |
| Общая embedding-настройка | `GET /agent/embedding-settings` | PATCH той же настройки, estimate и `POST /catalog/reindex` |

Передать ETag дословно, например `If-Match: "3"`, включая кавычки. При первой записи источника/TTL/embedding-настройки без сохранённого ресурса ревизия равна 0. `catalog_revision` — ревизия состава товаров, не If-Match команды. Ревизия настроек прайсов меняется также при изменении источника/финализации: после конфликта перечитать соответствующий ресурс.

Команды с `Idempotency-Key` получают отдельный устойчивый ключ на логическую операцию. При потере ответа повторить тот же URL, body, ключ и исходный If-Match. Новый body либо новая подтверждённая попытка после 409 требуют нового ключа. Авторизация выполняется и при replay. Не заменять ключ случайным при каждом сетевом retry.

Ответ 202 не содержит новую ревизию ресурса: перед следующей изменяющей командой выполнить GET нужного ресурса. ETag ответа создания upload принадлежит upload, а не импорту. PUT части не требует If-Match. После параллельной отправки частей перечитать upload; порядок прихода ответов не гарантирует максимальную revision.

## 3. Мастер импорта и загрузка частями

Все пути ниже имеют префикс `/api/v1/projects/{project_id}/catalog`.

| Шаг мастера | Запрос | Результат и следующее действие |
|---|---|---|
| Выбрать источник | `GET /source`, при изменении `PUT /source` | 200 SourceRead + ETag. Не создавать новый источник на каждую загрузку без изменения конфигурации |
| Зафиксировать файлы | `POST /imports` | 201 ImportRead + ETag. Один manifest на все файлы логического импорта |
| Создать загрузку файла | `POST /uploads` | 201 UploadRead + ETag; использовать выданные upload_id/part_size/total_parts |
| Отправить части | `PUT /uploads/{id}/parts/{n}` | 201 PartRead; 200 при идентичном повторе |
| Проверить целостность | `POST /uploads/{id}/complete`, `{}` | 202 operation_id; polling операции, затем GET upload до ready либо ошибки |
| Предпросмотр | `POST /imports/{id}/preview`, `{}` | 202 operation_id; GET `/imports/{id}/preview` до ready=true либо status=failed |
| Выбрать колонки/листы | `PATCH /imports/{id}/mapping` | 200 ImportRead + ETag. Сохранение сбрасывает старый preview/результат проверки |
| Проверить все строки | `POST /imports/{id}/start` | 202 operation_id; GET import до validated/failed |
| Применить в PostgreSQL | `POST /imports/{id}/finalize`, `{}` | 202 operation_id; после выполнения перечитать import, затем следить за indexing отдельно |
| Отменить | `POST /imports/{id}/cancel`, `{}` | 202 operation_id; затем GET import до cancelled. Допустимость отмены определяет backend |

Для файла 1 MiB при part_size=8 MiB отправляется одна часть ровно 1 MiB. Для 17 MiB — три части: 8 + 8 + 1 MiB. Нумерация с 1; диапазон файла для части n: `[(n−1)*part_size, min(n*part_size, file_size))`. Размер и SHA-256 manifest относятся ко всему исходному файлу, `X-Part-SHA256` — только к байтам текущей части. Последняя часть короче part_size. Использовать фактический part_size ответа, а не константу JS.

Браузер/BFF сохраняет сопоставление `(project_id, import_id, file_key, upload_id)`, исходный manifest и ключи повторов. После перезагрузки пользователь повторно выбирает тот же файл; проверить размер и полный SHA-256, запросить `GET /uploads/{id}`, отправить только missing_parts. accepted_parts на сервере — источник состояния, локальный процент загрузки не доказывает принятие части. Потеря ответа PUT допускает идентичный повтор; иные байты дают 409/422. Истёкший upload (410) нельзя продолжить: создать новую логическую попытку. Файлы временные, срок — из expires_at/effective limits.

Ниже небольшой воспроизводимый CSV (LF, включая последний перевод строки):

```csv
external_id;name;price;stock
p-001;Vacuum;14990.00;5
```

Файл имеет 53 байта и SHA-256 `8bef64799756ab134e7d8f4c1c9a617086b29b8f9c6852fa62d2ce47f131c6e0`. Для собственного файла обязательно вычислить его собственные значения.

`PUT /source`, If-Match из GET source, Idempotency-Key:

<!-- dto: SourceUpdate -->
```json
{"kind":"csv","mapping":{"encoding":"utf-8","delimiter":";","default_currency":"RUB"}}
```

`POST /imports`, Idempotency-Key; source_revision взять из сохранённого source:

<!-- dto: ImportCreate -->
```json
{"mode":"patch","source_revision":1,"files":[{"file_key":"main","filename":"price.csv","format":"csv","size_bytes":53,"sha256":"8bef64799756ab134e7d8f4c1c9a617086b29b8f9c6852fa62d2ce47f131c6e0"}]}
```

`POST /uploads`, If-Match свежего import и отдельный Idempotency-Key:

<!-- dto: UploadRequest -->
```json
{"purpose":"catalog","import_id":"00000000-0000-4000-8000-000000000001","file_key":"main","content_type":"text/csv"}
```

`PUT /uploads/{upload_id}/parts/1`: `Content-Type: application/octet-stream`, `Content-Length: 53`, `X-Part-SHA256` указанного CSV, Idempotency-Key. Тело — исходные 53 байта, без multipart, base64, JSON и изменения переводов строк. Для XLSX manifest.format=xlsx, а UploadRequest.content_type=`application/vnd.openxmlformats-officedocument.spreadsheetml.sheet`; бинарные части по-прежнему application/octet-stream.

После complete и preview, `PATCH /imports/{id}/mapping`:

<!-- dto: MappingUpdate -->
```json
{"source_revision":1,"mapping":{"encoding":"utf-8","delimiter":";","default_currency":"RUB","files":[{"file_key":"main","header_row":1,"empty_values":"retain","columns":{"external_id":1,"name":2,"price":3,"stock":4}}]}}
```

Колонки и header_row нумеруются с 1. Для XLSX выбрать видимые sheets явно; скрытые листы автоматически не импортируются. Список sheets, header_row и columns задаются на файл; для разных mappings листов использовать отдельные файлы. CSV encoding/delimiter/decimal_separator/group_separator задаются явно при неоднозначности. Mapping не исполняет формулы, макросы и внешние ссылки. source kind должен соответствовать формату файлов.

`POST /imports/{id}/start`, свежий If-Match import и отдельный Idempotency-Key:

<!-- dto: ImportStart -->
```json
{"confirm_empty_snapshot":false}
```

`patch` изменяет только переданные товары и поля, отсутствующие товары сохраняет. `snapshot` может деактивировать отсутствующие товары только после успешной проверки полноты всего manifest; отдельный файл не является отдельным snapshot. При ошибках показывать completeness.reasons и не обходить запрет финализации. Пустая замена требует явного пользовательского подтверждения и новой проверки с confirm_empty_snapshot=true. Это не настройка по умолчанию. empty_values=retain сохраняет прежнее значение пустой ячейки, clear явно очищает допускающее null поле; отсутствие колонки отличается от пустой ячейки.

## 4. Статусы, отчёт и готовность поиска

Poll `GET /api/v1/operations/{operation_id}`: queued → processing → succeeded|failed. После технического завершения всегда перечитать доменный ресурс: файл может иметь status=failed, preview — failed, а import — ошибку проверки даже при succeeded у job. Общая operation не возвращает содержимое отчёта, файлов и векторов. Не считать HTTP 202 окончательным успехом.

| Ресурс | Что показывает UI |
|---|---|
| UploadRead | received_size/expected_size, accepted_parts/missing_parts, verifying/ready/failed/expired |
| PreviewRead | ready, status, files[].sheets[].headers/sample_rows, error_code |
| ImportRead | status/stage, progress.read/processed/batch, validation_run/status, statistics, completeness и finalization_ready |
| ImportRead.indexing | pending/processing/ready/failed, operation_id, generation_id, catalog_revision |
| CatalogReindexRead | building/active/retired/failed/cancelled, indexed_products/total_products, job_status, cancel_requested, error_code |

Показать два отдельных результата: «Прайс применён» после успешной PostgreSQL-финализации и «Поиск обновлён» только после indexing.status=ready. При ошибке индексации не загружать прайс повторно автоматически: прежнее активное поколение сохраняется; восстановление/перестройка — отдельная команда. Пока индекс отстаёт, 503 catalog_index_updating означает ожидание синхронизации, а не отсутствие товара.

Ошибки строк читать `/imports/{id}/errors?limit=20&cursor=...`: filename/file_key, sheet_name, source_row_number, field, code, message, severity, blocks_snapshot. Cursor привязан к validation_run; после изменения mapping/перезапуска проверки старый cursor отбросить. Полный CSV скачивать `/imports/{id}/errors/export` потоково, сохраняя Content-Type и Content-Disposition. Не оборачивать CSV в JSON и не загружать весь отчёт в PHP-память. Формулы в экспорте обезвреживает backend.

Начальный интервал polling — 1 секунда, затем 2/4/8 секунд с jitter и пределом 10 секунд; это рекомендация UI. При скрытии/закрытии экрана остановить polling, при возврате перечитать ресурс. Ограничение ожидания экрана не отменяет job. Состояние неизвестно из-за сети — показать «Проверяем состояние», сохранить operation_id и повторить GET, не создавать новую команду.

## 5. Поиск, цены и сроки свежести

| Запрос | Назначение |
|---|---|
| `GET /catalog/products?limit=20&cursor=...` | Управленческий список PostgreSQL, до 100 на страницу; не ограничен окном движка |
| `GET /catalog/products/{id}` | Текущая карточка PostgreSQL и freshness |
| `GET /catalog/search?q=пылесос&limit=20` | Бесплатный keyword/SKU поиск, до 100 на страницу и 1 000 ранжированных кандидатов |
| `POST /catalog/search` | Явный semantic/hybrid запрос, 202 operation_id, результат в operations.result |

Для GET доступны category/currency/price_min/price_max/in_stock и attributes как JSON-строка; кодировать через URLSearchParams, а не конкатенацией строк. Предлагать только имена из GET `/catalog/settings`.filterable_attributes. Source declaration сама по себе не даёт разрешения фильтровать атрибут. Не передавать project_id/index/raw filter/space в параметры поиска.

Поиск по вводу: debounce 300 ms, отмена/игнорирование устаревших ответов. Keyword лимит 60 запросов/60 секунд на пользователя/проект. Смена запроса/фильтров/поколения сбрасывает cursor. Платный поиск не вызывать на каждую клавишу и не создавать повтор при сетевой потере ответа. Лимит платного запуска — 10 новых операций/минуту; semanticRatio hybrid задаёт backend.

<!-- dto: ProductSearchRequest -->
```json
{"query":"беспроводной пылесос","mode":"hybrid","filters":{"currency":"RUB","price_max":"25000.00","in_stock":true},"top_k":5}
```

Карточка и фильтры передают денежные значения строками; currency обязательна для price bounds, конвертации нет. ProductRead.stock тоже строка либо null. Не использовать PHP float/JS Number как источник расчёта цены. Nullable значение не заменять нулём. outcome=not_found показывать как отсутствие подходящих результатов; ambiguous — список кандидатов; unavailable/503 — временная ошибка, а не «товара нет».

Freshness price/stock независима: source_current, expired или unknown плюс confirmed_at/source_as_of/source_valid_until/expires_at/import_id. Истёкшую цену показывать как последнюю известную с датой, не как подтверждённое предложение. source_current означает действующий загруженный прайс, а не живой складской остаток. Без TTL/valid_until прайс не истекает сам по себе. Цена/остаток перечитываются из PostgreSQL, изменение TTL/цены/остатка не требует пересчёта embeddings.

Изменение TTL, `PATCH /catalog/settings`, If-Match именно прайсов и Idempotency-Key:

<!-- dto: CatalogSettingsUpdate -->
```json
{"price_ttl_seconds":null,"stock_ttl_seconds":86400}
```

PATCH частичный: пропуск сохраняет поле, null отключает TTL, положительное целое задаёт секунды (до 2147483647). Неизменившиеся значения не увеличивают revision. Ответ содержит read-only catalog_revision/active_generation_id/filterable_attributes; эти поля нельзя отправлять в PATCH. Изменение модели через этот endpoint запрещено.

## 6. Общая embedding-модель и поколения

Список моделей — `GET /api/v1/llm/models?capability=embeddings`; использовать model_id + version выбранного элемента, не произвольное имя провайдера. GET/PATCH `/projects/{id}/agent/embedding-settings` — один ресурс для прайсов и БЗ; `/knowledge/settings` — совместимый alias той же revision. Первоначальный выбор уже делает backend; фронт не должен молча менять его порядком элементов своего списка.

<!-- dto: KnowledgeSettingsUpdate -->
```json
{"embedding_model_id":"embedding-model-from-catalog","embedding_model_version":1}
```

Это пример формы, для реального запроса подставить активную пару из /llm/models. Поля отправляются парой; null/null очищает выбор. После PATCH показать выбранную модель, selected_model_available, catalog_reindex_required/knowledge_reindex_required и модели действующих поколений раздельно. Смена выбора сама по себе не перестраивает/не выключает индексы.

Оценка `POST /projects/{id}/agent/embedding-settings/reindex/estimate`, If-Match общей embedding-настройки:

<!-- dto: EmbeddingEstimateRequest -->
```json
{"domains":["catalog"]}
```

Ответ — верхняя граница резерва (estimate_kind=context_window_reserve_upper_bound, price_is_fixed=false), без платного вызова. Перед запуском показать оценку пользователю; она не фиксирует тариф и не равна окончательному списанию. Каждый последующий embedding проходит billing preflight по текущему тарифу и settlement по фактическим prompt_tokens.

`POST /catalog/reindex`, body `{}`, If-Match общей embedding-настройки и Idempotency-Key → **202 CatalogReindexRead с id и job_id**, не OperationRead. id — generation_id, job_id можно опрашивать через /operations. Для состояния индекса предпочитать `GET /catalog/generations/{id}`; он поддерживает как явную перестройку, так и автоматическое поколение после импорта. `GET /catalog/generations?limit=20&cursor=...` возвращает `{items,next_cursor}` для восстановления экрана после перезагрузки; до 100 на страницу, cursor — UUID, порядок по ID, не по времени.

`POST /catalog/generations/{id}/cancel` → 202 CatalogReindexRead; этот endpoint не принимает If-Match/Idempotency-Key и не требует JSON body. До фактического cancelled продолжать polling. Нельзя отменять active/retired/failed поколение. Каталог и БЗ перестраиваются независимо, активный указатель меняется только после проверки нового поколения. knowledge/reindex имеет отдельный контракт KnowledgeReindexRead; не предполагать универсальный `{operation_id}` для любого ответа 202.

## 7. Ошибки и повтор запросов

Шаг 10 добавляет к поколениям search_checked_at/search_integrity_status/search_integrity_error. Показывать mismatch/unavailable как проблему поисковой копии; 503 catalog_index_unhealthy не означает отсутствие товара. Перестройка по прежним API требует отдельного действия пользователя; при пустом выборе модели каталог можно восстановить в keyword-only режиме без embedding. Подробности — [CATALOG_OPERATIONS](CATALOG_OPERATIONS.md).

Python возвращает `{error:{code,message,request_id,details}}`; BFF сохраняет HTTP status, JSON и request_id, не превращает ошибки в HTTP 200 и не показывает stack trace. Текст message — для отображения, логика UI опирается на code/status. Валидация полей содержит details с field/reason. Прокси может вернуть HTML/пустой ответ (например, nginx 413): BFF нормализует его как собственную транспортную ошибку, не выдавая за JSON Python.

| HTTP | Реакция компонента |
|---|---|
| 401 | Обновить авторизацию по существующему протоколу; не делать бесконечный retry |
| 402 | Показать ограничение тарифа/баланса; не повторять платную команду автоматически |
| 403/404 | Показать отсутствие доступа/ресурса; прекратить polling чужого ресурса |
| 408/сетевая потеря/5xx | Перечитать состояние; повтор допустимой команды только с прежним ключом и идентичным запросом |
| 409 | Перечитать ресурс. revision/source/catalog/cursor конфликт требуют обновления контекста; part_conflict нельзя обходить новым ключом |
| 410 | Upload истёк; новая попытка загрузки, а не продолжение старой |
| 413 | Превышен размер/квота; использовать /limits, не повторять те же байты вслепую |
| 415/422 | Исправить формат/поля/mapping, показать безопасные details |
| 428 | Отсутствует If-Match; получить ETag соответствующего ресурса |
| 429 | Соблюдать Retry-After (для поиска 60 секунд); если его нет, использовать backoff |
| 503 search unavailable/index updating | Показать ожидание/недоступность поиска и повторять только безопасные чтения |

## 8. Потоковая передача и приёмка Битрикса

GET /catalog/limits задаёт текущие лимиты: файл по умолчанию до 64 MiB, импорт 256 MiB, часть до 8 MiB, до 32 файлов, до 500 000 строк, upload TTL 24 часа. Лимиты вложений чата к прайсам не относятся. Настройки сервера могут отличаться; UI читает effective limits. Квоты проекта/аккаунта и резерв private storage контролирует Python.

BFF проксирует одну часть за запрос из входного потока в исходящий, с проверкой допустимого размера и без `file_get_contents` всего прайса/склейки частей в PHP. При необходимости использует закрытый временный файл только для текущей части, удаляемый после отправки. Полный прайс собирает Python worker. Для streaming HTTP-клиент PHP использует поток чтения, например cURL upload/READFUNCTION, а не строковый POSTFIELDS с содержимым всего файла. Путь/host Python API берутся из серверной конфигурации, не из browser body; TLS проверяется.

Передача сохраняет Authorization (формирует BFF), Content-Type, Content-Length, X-Part-SHA256, Idempotency-Key, If-Match. Обратно передавать ETag, Retry-After, Content-Type/Content-Disposition и request_id. Не передавать входной browser Authorization как произвольную учётную запись платформы. Для пользовательских данных отключить BFF/proxy cache; изменяющие команды не кэшируются.

На обеих прокси-границах размер тела запроса должен вмещать часть с накладными расходами: начальная настройка nginx client_max_body_size=10m; для multipart-приёма на стороне Битрикса PHP upload_max_filesize=10M и post_max_size=12M. Между BFF и Python часть всегда raw octet-stream. Эти значения относятся к части, не ко всем 17 MiB. Для PHP raw PUT путь обработки отличается от multipart; проверить фактический SAPI и не полагаться на одни upload_* directives. Контролировать temp disk, cleanup и конечный transport timeout (начально 150 секунд при backend upload timeout 120 секунд). Parser/indexing выполняются после 202 и не требуют держать PHP-запрос открытым.

Нужные инфраструктурные параметры и способ потокового чтения сверены с [PHP cURL](https://www.php.net/manual/en/function.curl-setopt.php), [PHP upload directives](https://www.php.net/manual/en/ini.core.php#ini.post-max-size) и [nginx client_max_body_size](https://nginx.org/en/docs/http/ngx_http_core_module.html#client_max_body_size). Конкретные конфигурационные файлы и лимиты действующего Битрикса здесь не изменялись.

Приёмка в репозитории Битрикса: 1 MiB одной частью; 17 MiB с обрывом/перезагрузкой и возобновлением; XLSX с выбранными листами; несколько файлов одного snapshot; 409 другого редактора; 410/413/422/429; preview/validation domain error при completed job; скачивание CSV; ошибка индексации при применённом прайсе; keyword debounce; один платный поиск при сетевом повторе; смена embedding-модели с независимым прогрессом двух доменов; проверка project isolation. Эти проверки реального UI/PHP-прокси входят в общую приёмку и не подменяются прямыми тестами Python API.
