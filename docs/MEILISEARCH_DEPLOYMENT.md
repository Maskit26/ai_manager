# Meilisearch: локальный запуск и серверная служба

Проверенный статус: локальный Windows и сервер `159.194.253.252` — Meilisearch 1.60.1 запущен на localhost:7700. Серверная служба включена в автозапуск, проверены restart и smoke test после него. На сервере проверку можно повторить командой `python3 /opt/meilisearch/1.60.1/smoke-check.py check --environment-file /etc/meilisearch/meilisearch.env` от root. Это проверка службы; search adapter backend подключается в следующих шагах.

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

Служба автоматически запускается после перезагрузки, слушает только `127.0.0.1:7700`, telemetry отключена. Бюджет indexing memory — четверть RAM, максимум 2 GiB; indexing threads — половина доступных CPU, минимум один. Эти значения уточняются нагрузочной проверкой; отдельно наблюдать общий RSS и диск. HTTP payload limit — 100 000 000 bytes. Snapshot создаётся каждые сутки в закрытом каталоге данных. Snapshot на том же диске не заменяет внешнюю резервную копию.

Диагностика: `systemctl status meilisearch.service`, `journalctl -u meilisearch.service`. Для резервного копирования переносить завершённые snapshots в защищённое хранилище; перед обновлением версии создать backup и проверить восстановление на отдельном экземпляре. Master key ротируется изменением защищённого environment file и перезапуском службы; runtime API keys при последующем подключении backend управляются отдельно и не выдаются браузеру/Bitrix.

## Приёмка инфраструктуры

Скрипт `check` проверяет версию, `/health`, отказ без ключа, авторизованное создание временного индекса, подтверждение async tasks, запись двух документов, фильтрацию по проекту и подтверждённое удаление временного индекса. Это проверка движка, не доказательство backend tenant isolation. Дополнительно проверить localhost bind, автозапуск и повторную проверку после рестарта серверной службы.

В этом шаге backend adapter, production wiring, `products`/`kb_chunks`, runtime API keys и оплачиваемые embedding-вызовы ещё не создаются. Движок подготавливается к следующим шагам Части 7. Статус фактической установки записывается в DATA_MODEL_DESIGN отдельно для локального компьютера и сервера.

Источники: [release](https://github.com/meilisearch/meilisearch/releases/tag/v1.60.1), [конфигурация](https://www.meilisearch.com/docs/resources/self_hosting/configuration/reference), [асинхронные операции](https://www.meilisearch.com/docs/capabilities/indexing/tasks_and_batches/async_operations).
