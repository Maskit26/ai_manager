# Воркер каталога, БЗ и фонового обслуживания

Платформа использует четыре службы приложения: существующие API, обработку входящих сообщений и отправку ответов, а также один `ai-seller-catalog.service`. Meilisearch и PostgreSQL остаются отдельными инфраструктурными службами.

Общий процесс читает `catalog_upload`, `catalog_import`, `catalog_sync`, `catalog_reindex`, `knowledge_reindex`, `catalog_search`. Очереди выбираются по кругу, внутри каждой сохраняются сроки доступности/приоритеты и PostgreSQL SKIP LOCKED. По умолчанию одновременно выполняются до двух фоновых заданий; lease, heartbeat, retry и журнал биллинга используются прежние. Входящие сообщения и доставка ответов в этот набор не входят.

Один ai-seller-catalog обслуживает все проекты: отдельного процесса на tenant нет. В каждом задании закреплён project_id, SQL и Meilisearch ограничиваются project/generation, списание относится к аккаунту проекта. Два параллельных задания — общий лимит сервиса, а не квота каждого проекта. Чередование очередей выполняется по типам задач; отдельного планировщика долей ресурсов между tenants сейчас нет.

В том же процессе раз в 10 минут запускается существующая очистка истёкших загрузок, idempotency/test sessions, retention и reconciliation резервов. Подтверждённое удаление проекта по-прежнему требует поискового cleanup и проверки retention. Очистка загрузок не зависит от Meilisearch; ошибка обслуживания логируется и не останавливает исполнение очередей. Отдельных catalog services, cleanup timer и scheduler service не требуется.

Шаг 10 добавляет в тот же loop сверку поисковых поколений и общий барьер удаления (квитанции → оба индекса → private storage → SQL). Порядок rollout/rebuild и реакции на mismatch/ambiguous — [CATALOG_OPERATIONS](../../docs/CATALOG_OPERATIONS.md). Перед первым включением новой очистки нужно остановить старых отправителей и дождаться их Meilisearch tasks; смешивать версии writer/purge нельзя. Дополнительных env-параметров и служб для этой сверки нет.

## Установка после получения кода через Git

```bash
cd /opt/ai_manager
uv sync --frozen
sudo install -m 0644 deploy/catalog/ai-seller-catalog.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now ai-seller-catalog.service
sudo systemctl status ai-seller-catalog.service --no-pager
```

Сначала обновляется код: старый CLI не поддерживает `--background`. При последующих обновлениях Python-кода достаточно `sudo systemctl restart ai-seller-catalog.service`; unit переустанавливается только при изменении его настроек. Код приложения и `.env` не дублируются.

После получения шага 8 через Git поисковые tools/API включаются перезапуском `ai-seller-api.service`, `ai-seller-worker.service` и `ai-seller-catalog.service`. Платный поиск поступает в `catalog_search` того же общего процесса; отдельный unit и новые переменные окружения не нужны. Тариф/embedding entitlement проверяет существующий billing-путь. Миграции применяются перед запуском обновлённого кода.

Если ранее вручную устанавливались раздельные службы, перед включением общего процесса отключить именно их:

```bash
sudo systemctl disable --now ai-seller-catalog-worker.service ai-seller-catalog-import.service ai-seller-catalog-sync.service ai-seller-catalog-reindex.service ai-seller-catalog-cleanup.timer
sudo systemctl stop ai-seller-catalog-cleanup.service
```

На проверенном сервере эти старые units отсутствовали. Входящие сообщения/API/outbound отключать не требуется. Периодическое обслуживание запускается только общим worker; не добавлять параллельный cron/timer для тех же runner-функций.

API и общий worker должны использовать один закрытый `CATALOG_UPLOAD_STORAGE_ROOT` и пользователя `ai-seller`. Уже настроенный путь менять не требуется. Стандарт `.runtime/catalog_uploads` относительно `/opt/ai_manager` допустим; `/var/lib/ai_manager/catalog_uploads` — альтернативный общий путь при отдельной настройке. Каталог не публикуется фронтендом и не хранится в Git. Все прежние лимиты файлов, частей, CSV/XLSX и parser сохраняются.

Настройки с готовыми defaults: `BACKGROUND_WORKER_CONCURRENCY=2` (1–4), `BACKGROUND_MAINTENANCE_INTERVAL_SECONDS=600`. Переносить их в серверный `.env` нужно только для изменения значений.

Локальный запуск: `.venv\Scripts\ai-seller-worker.exe --background`. Ручной `--queue <name>` сохранён для диагностики, но отдельных постоянных служб под каждую очередь нет. Новый прайс обрабатывается через прежние upload/preview/start/finalize API, затем автоматически синхронизируется с Meilisearch. Явная перестройка каталога/БЗ идёт через прежние API; зарегистрированные модельные spaces и раздельные runtime keys по-прежнему обязательны для платной индексации.
