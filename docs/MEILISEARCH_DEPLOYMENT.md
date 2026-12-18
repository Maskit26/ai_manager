# Meilisearch: локальный запуск и серверная служба

Проверенный статус: локальный Windows и сервер `159.194.253.252` — Meilisearch 1.60.1 запущен на localhost:7700. Серверная служба включена в автозапуск, проверены restart и smoke test после него. На сервере проверку можно повторить командой `python3 /opt/meilisearch/1.60.1/smoke-check.py check --environment-file /etc/meilisearch/meilisearch.env` от root. Это проверка службы; backend adapter дополнительно реализован и проверен на временных индексах, как описано ниже.

Зафиксирован Community release **1.60.1**. Windows amd64 SHA-256: `86ce09b09df50a0705bf4872c7c09e554122af1f2b9d0ff3ccbd92370ae6e2b3`; Linux amd64: `26c0be1309175050ce9b4d86b0f7653575af77595c1c4504a9892c1d1ecf7a27`. Бинарные файлы скачиваются только из официального GitHub release; checksum проверяется перед запуском. Обновление версии — отдельная операция после backup и проверки.

## Локальный Windows

Из корня проекта:

```powershell
python scripts/meilisearch_local.py start
python scripts/meilisearch_local.py check
```

Первый запуск скачивает binary, генерирует master key и запускает отдельный скрытый процесс на `127.0.0.1:7700`. Используется production mode и обязательная авторизация. Повторный запуск проверяет уже работающий экземпляр. Установка WSL и контейнеров не требуется. После перезагрузки Windows выполнить `start` снова; системный автозапуск на рабочем компьютере не устанавливается.

Файлы находятся в игнорируемом Git каталоге `.runtime/meilisearch`: `master.key`, `pid`, `data.ms`, `snapshots`, `dumps`, приватные логи и binary. ACL разрешает доступ текущему Windows-пользователю и SYSTEM. Секрет не выводится и не передаётся в аргументах процесса. Индексация ограничена одним потоком и бюджетом памяти 512 MiB; это не предел общего RSS процесса.

Чтобы остановить процесс, прочитать PID из `.runtime/meilisearch/pid`, проверить, что `Get-Process -Id <PID>` указывает на binary этого проекта, затем выполнить `Stop-Process -Id <PID>`. Сначала остановить процесс и только затем перемещать/архивировать данные. Не удалять data.ms для обновления версии.

## Сервер Linux x86_64

Порт туннеля PostgreSQL `5433` ведёт на серверный PostgreSQL `5432`; этот туннель не даёт прав управления Linux. Для установки Meilisearch требуется SSH-пользователь с root/sudo. Перед запуском сохранить действующий Meilisearch backup, если служба уже существует: installer отказывается заменять активную службу.

Передать на сервер файлы `deploy/meilisearch/install.sh`, `deploy/meilisearch/meilisearch.service` и `scripts/meilisearch_local.py`, сохранив структуру каталогов. Например, из локального PowerShell (SSH сам запросит аутентификацию в пользовательском терминале):

```powershell
ssh root@159.194.253.252 'mkdir -p /tmp/ai-manager-meilisearch/deploy/meilisearch /tmp/ai-manager-meilisearch/scripts'
scp deploy/meilisearch/install.sh deploy/meilisearch/meilisearch.service root@159.194.253.252:/tmp/ai-manager-meilisearch/deploy/meilisearch/
scp scripts/meilisearch_local.py root@159.194.253.252:/tmp/ai-manager-meilisearch/scripts/
```

В серверном терминале:

```sh
bash /tmp/ai-manager-meilisearch/deploy/meilisearch/install.sh
systemctl is-active meilisearch.service
curl --fail http://127.0.0.1:7700/health
python3 /tmp/ai-manager-meilisearch/scripts/meilisearch_local.py check --environment-file /etc/meilisearch/meilisearch.env
ss -ltnp 'sport = :7700'
```

Требуются `curl`, `openssl`, `python3`, `systemd`, `sha256sum`. Отдельный пользователь `meilisearch`, binary `/opt/meilisearch/1.60.1/meilisearch`, данные `/var/lib/meilisearch` (0700), конфигурация `/etc/meilisearch/meilisearch.env` (root:meilisearch, 0640). Installer генерирует ключ на сервере и сохраняет существующую конфигурацию. Не выводить env-файл в терминал/логи и не присылать его содержимое в чат.

Служба автоматически запускается после перезагрузки, слушает только `127.0.0.1:7700`, telemetry отключена. Бюджет indexing memory — четверть RAM, максимум 2 GiB; indexing threads — половина доступных CPU, минимум один. Systemd задаёт MemoryHigh=40% RAM, MemoryMax=50% RAM, CPUWeight=25; installer устанавливает CPUQuota=50% × число CPU. Для одного CPU quota=50%. Это начальные бюджеты до нагрузочной проверки, а не предел общего RSS, равный indexing memory. ExecStartPre проверяет root-owned checksum manifest `/opt/meilisearch/1.60.1/meilisearch.sha256`; installer создаёт его из закреплённого SHA-256. HTTP payload limit — 100 000 000 bytes, пакет адаптера — максимум 1000 документов и 8 MiB фактического JSON. Snapshot создаётся каждые сутки в закрытом каталоге данных. Snapshot на том же диске не заменяет внешнюю резервную копию.

Диагностика: `systemctl status meilisearch.service`, `journalctl -u meilisearch.service`. Для резервного копирования переносить завершённые snapshots в защищённое хранилище; перед обновлением версии создать backup и проверить восстановление на отдельном экземпляре. Master key ротируется изменением защищённого environment file и перезапуском службы; runtime API keys при последующем подключении backend управляются отдельно и не выдаются браузеру/Bitrix.

## Подключение backend

Административный bootstrap создаёт `products`/`kb_chunks`, их профили и два ключа v3, ограниченных этими индексами. Search key: search/settings.get/indexes.get. Indexing key: documents.get/add/delete, settings.get, indexes.get, tasks.get. Ни один runtime key не меняет settings, не создаёт/удаляет индексы и не управляет ключами. Master key передаётся только явному административному клиенту, не сохраняется в Settings приложения и не используется как fallback. В 1.60.1 действие version является глобальным и несовместимо с index-scoped ключом: точная версия проверяется административным bootstrap и checksum gate службы, а runtime readiness проверяет авторизацию и профили индексов.

Products searchable: sku_normalized/external_id/sku/name/category/brand/attributes/description; filterable: project_id/generation_id/object_type/active/category/currency/price/in_stock и явно разрешённые attributes из MEILISEARCH_FILTERABLE_PRODUCT_ATTRIBUTES. Sortable: price/name_sort; typo tolerance отключена для SKU и external ID. KB searchable: content; scope-фильтры те же. Ответы поиска по обоим индексам по умолчанию содержат только ID и scope, без текста и коммерческих значений. Окно ранжированного поиска — 1000. Значения цены и остатка для ответа покупателю подтверждаются PostgreSQL.

Локально, из корня проекта:

```powershell
python scripts/meilisearch_bootstrap.py --credentials-file .runtime/meilisearch/master.key --output-env .env
python scripts/check_meilisearch_backend.py --master-key-file .runtime/meilisearch/master.key
```

На сервере после получения этих скриптов через Git:

```sh
/opt/ai_manager/.venv/bin/python /opt/ai_manager/scripts/meilisearch_bootstrap.py --credentials-file /etc/meilisearch/meilisearch.env --output-env /opt/ai_manager/.env
/opt/ai_manager/.venv/bin/python /opt/ai_manager/scripts/check_meilisearch_backend.py --master-key-file /etc/meilisearch/meilisearch.env --backend-env-file /opt/ai_manager/.env
```

При переходе на шаг 6 bootstrap нужно выполнить повторно после Git pull: он создаст v3 credentials и атомарно обновит выбранный `.env`, сохранив владельца и режим доступа. Затем перезапустить API и workers, чтобы они загрузили v3. После этого повторить bootstrap с `--revoke-legacy-keys`: удаляются только детерминированные v2 search/indexing keys этих двух индексов. До рестарта не отзывать старые ключи. Обычный startup не меняет общие settings; `.env` и данные движка не приходят из Git. Локально v3 bootstrap выполнен; на сервере в рамках шага применены профиль индексов, checksum gate и resource limits, а backend credentials оставлены для штатного Git rollout.

Пространства регистрируются только административно, до платной перестройки. К bootstrap-команде добавить `--space MODEL_ID MODEL_VERSION DIMENSION` (можно повторить для нескольких моделей). Пространство создаётся в обоих индексах; имя включает модель/версию/размерность. Перед добавлением userProvided space существующие документы получают null opt-out нового пространства без перезаписи прежних векторов. Платформенный лимит — 128 пространств на индекс. Для одного model_id/version при построении БЗ должна быть зарегистрирована одна однозначная размерность. Worker не меняет глобальные настройки: незарегистрированное/конфликтующее пространство блокируется до создания провайдера и списания. GET health не означает, что пространство модели настроено.

`Settings` требует URL и оба runtime key; читает имена индексов, connect/search/task timeout, max_connections/max_keepalive_connections и административный allowlist фильтруемых attributes. Логи маскируют ключи; транспортные INFO/DEBUG logs отключены. HTTP pool закрывается при shutdown. Production reindex и knowledge.search используют существующую factory. `/ready` проверяет полный профиль обоих индексов и сохраняет HTTP 200/degraded при сбое поиска, пока PostgreSQL доступен. Инфраструктурные transport counters не содержат документов, credentials или запросов покупателя.

`check_meilisearch_backend.py` создаёт только временные UUID-qualified индексы и ограниченные тестовые ключи. Реальный backend adapter проверяется с ними: одинаковые chunk IDs разных проектов, разные поколения, несколько моделей одинаковой и разной размерности, сохранение прежних векторов при регистрации новой модели, scoped cleanup и запрет записи read-ключом. После проверки временные индексы и ключи удаляются. На сервере проверка выполнялась из временного каталога исходников, чтобы не подменять код текущего рабочего приложения до Git deploy.

Существующий knowledge.search выполняет векторный retrieval активного поколения. Подготовленные каталожные операции используют CatalogIndexOperation: submitting фиксируется до HTTP, task UID — после квитанции. Короткий poll выполняется без открытой SQL-транзакции, сохраняет состояние/следующее время с backoff и допускает новый процесс. Таймаут не теряет UID; 404 истории задачи переводит операцию в ambiguous с сохранением UID. Потеря HTTP-квитанции не приводит к слепой повторной отправке. Исполнитель каталога реализован шагом 7: после Git deploy запустить очереди catalog_sync/catalog_reindex по [инструкции](../deploy/catalog/README.md). Платные векторы сохраняются с settlement и повторно используются при восстановлении отдельного поколения. Неизвестная отправка оставляет поколение скрытым; восстановление использует новое scope. Поисковые tools остаются шагом 8, полный RAG — Частью 8.

### Результаты инфраструктурной проверки

Скрипт `check` проверяет версию, `/health`, отказ без ключа, авторизованное создание временного индекса, подтверждение async tasks, запись двух документов, фильтрацию по проекту и подтверждённое удаление временного индекса. Это проверка движка, не доказательство backend tenant isolation. Дополнительно проверить localhost bind, автозапуск и повторную проверку после рестарта серверной службы.

Live-проверка шага 6 дополнительно покрывает реальную PostgreSQL во временной схеме, восстановление UID новым клиентом, failed task, timeout, потерю квитанции после реального принятия engine, конкурирующий обработчик, отсутствие SQL-транзакции во время HTTP, scoped cleanup, ротацию временных v2 keys и блокировку незарегистрированной модели до оплаты. Флаги `--restart-service --restore-snapshot` предназначены для root на Linux: первый проверяет restart службы, второй создаёт snapshot и импортирует его в отдельный private экземпляр на случайном localhost-порту с памятью индексатора 64 MiB/одним потоком, затем завершает процесс и удаляет recovery directory. Эти проверки выполнены на сервере. Новых постоянных таблиц и миграций БД в шаге 6 нет.

Источники: [release](https://github.com/meilisearch/meilisearch/releases/tag/v1.60.1), [конфигурация](https://www.meilisearch.com/docs/resources/self_hosting/configuration/reference), [асинхронные операции](https://www.meilisearch.com/docs/capabilities/indexing/tasks_and_batches/async_operations).
