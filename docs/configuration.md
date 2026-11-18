# Конфигурация

Bootstrap-настройки: поставочный `appsettings.json` в каталоге установки (значения по умолчанию, заменяется каждым релизом) плюс файл площадки `%ProgramData%\ErpOnecAgent\config\appsettings.site.json` (только значения площадки, обновлением не затрагивается; массивы из него заменяют поставочные целиком). См. «Обновление релиза» в `installation.md`. Секрет 1С хранится отдельно в DPAPI blob под ACL service account.

- `Agent.AgentId`, `SiteId` — стабильные уникальные идентификаторы агента и площадки.
- `Agent.DataDirectory` — локальный NTFS-каталог.
- `Agent.HeartbeatIntervalSeconds`, `HealthCheckIntervalSeconds` — независимые интервалы телеметрии и проверки обоих endpoint 1С.
- `Erp.BaseUrl` — только HTTPS; базовый API добавляется автоматически.
- `Erp.ClientCertificateThumbprint` — thumbprint сертификата `LocalMachine\My`.
- `OneC.HealthProbeOData` (по умолчанию `true`) и `Agent.HealthCheckIntervalSeconds` (по умолчанию `30`) — проверка доступности 1С. При `true` каждая проверка — два запроса (`GET health` расширения и OData), при `false` — один `GET health` (он читает хранилище базы), а OData считается доступным, если ответил `health`; настоящий отказ OData всё равно виден в ближайшей выгрузке. Каждый запрос — сеанс 1С и записи в журнале регистрации, поэтому для рабочей базы рекомендовано `false` и интервал 60–120 с (так в шаблоне `installer/site-kit/appsettings.site.production.json`).
- `OneC.QuietWindowLocal` (по умолчанию пусто — окна нет) — ежедневный интервал **местного** времени компьютера вида `ЧЧ:мм-ЧЧ:мм` (может переходить через полночь), в который агент ничего не отправляет в 1С: нет проверок доступности, проверки базы и выгрузок. Для компьютера, который перезагружается по расписанию при опубликованной файловой базе: например `04:45-05:15` при перезагрузке в 05:00. Внутри окна запрос к 1С не уходит из процесса вообще (обработчик HTTP), состояние доступности 1С остаётся прежним. `OneC.QuietLeadMinutes` (по умолчанию `10`) — выгрузка не начинается, если до окна осталось меньше этого времени. Всё, что должно было начаться, начинается после окна. В журнале: `ONEC_QUIET_WINDOW_ENTERED`, `ONEC_QUIET_WINDOW_LEFT`. Окно не заменяет штатную остановку веб-сервера перед перезагрузкой: базу держит открытой он.
- `Erp.AttemptTimeoutSeconds` (по умолчанию `30`) — сколько один обычный запрос к ERP (heartbeat, сессия, конфигурация, результат команды) ждёт ответа; от 5 до `RequestTimeoutSeconds`. ERP считает агент молчащим только через 180 с, поэтому 30 с не задерживают оповещения. На длинный опрос команд и передачу пакетов не влияет — у них свои пределы (`LongPollSeconds`, `TransferTimeoutSeconds`).
- `OneC.ODataBaseUrl`, `CommandApiBaseUrl` — локальные endpoints 1С.
- `Commands.SupportedTypes` — allowlist; неизвестный тип fail-closed уходит в dead letter.
- `Storage.FailedBatchRetentionDays` (по умолчанию 7) — через сколько дней удаляются файлы недоставленных пакетов: `dead_letter` закрытого run и файлы в `spool/quarantine`. Файлы чувствительных сущностей (`deleteBatchAfterAck`) удаляются сразу.
- `Etl.MaxAutoRecoveries` (по умолчанию 3) — A04: сколько раз подряд агент сам восстанавливает выгрузку, прерванную остановкой процесса. 0 — только ручное разрешение (R1). С 1.3.17 не ограничивает повторы прогона, ни один пакет которого ERP не сохранил (см. ниже).
- `Etl.NotStoredRetryInitialDelaySeconds` (по умолчанию 30) и `Etl.NotStoredRetryMaxDelayMinutes` (по умолчанию 60), с 1.3.17 — если ERP подтвердил, что ни один пакет заблокированного прогона не сохранён, агент повторяет его без ограничения числа попыток. Пауза перед повтором: 30 с, затем удваивается до 1 ч. Пока пауза не прошла, ERP о пакетах не спрашивают.
- `Etl.AutoResetAfterHours` (по умолчанию 24), с 1.3.17 — прогон, неразрешённый дольше этого срока, агент сбрасывает сам: R1 `abandon` оператором `agent:auto-reset`, наборы освобождаются, ставится новая полная выгрузка. В журнале `ETL_AUTO_RESET`, в heartbeat причина `ETL_AUTO_RESET` до первого успешного прогона. 0 — автосброс выключен.
- `Etl.Entities` — явные поля и стратегия каждой сущности; выгрузки `select *` нет.
  - `DeleteBatchAfterAck` (по умолчанию `false`) — для чувствительных сущностей (телефоны контрагентов): файл пакета удаляется сразу после ACK ERP, остаются только метаданные. Если такая сущность пропадёт из конфигурации ERP (отзыв), незавершённые run с ней блокируются `ENTITY_REVOKED`, а все оставшиеся файлы сущности удаляются. Флаг не входит в fingerprint домена: его смена не требует новой базовой выгрузки. Подробности: `docs/remediation/revocation-retention-e3b.md`.
- `Etl.SafetyLagSeconds` — отступ верхней границы окна от текущего времени; `RunOnStartup` управляет немедленным запуском после старта.
- `Etl.ScheduleOffsetMinutes` (по умолчанию `1`) — плановые выгрузки привязаны к часам, а не к моменту запуска службы: каждые `IntervalMinutes` от начала эпохи Unix плюс это смещение. При интервале 60 и смещении 1 — в минуту :01 UTC каждого часа. После перезапуска службы первая выгрузка — ближайшая такая отметка. `-1` возвращает прежнее поведение «запуск + N × интервал». Момент следующей выгрузки пишется в журнал: `ETL_SCHEDULE NextRunUtc=…`.
- `Etl.RunAfterUpdate` (по умолчанию `true`) — первый запуск новой версии агента сразу начинает плановую выгрузку, не дожидаясь отметки на часах; следующие — по часам. Повторный запуск той же версии выгрузку не вызывает. Версия запоминается в `agent_state` (`etl.last_scheduled_agent_version`) в момент начала этой выгрузки; в журнале — `ETL_RUN_AFTER_UPDATE`. Это обычная плановая выгрузка (`incremental`): наборы с окном читаются за окно, полную выгрузку по-прежнему запрашивает ERP командой `start_full_sync`.
- `Etl.CatchUpMissedRun` (по умолчанию `true`) — если агент запустился и видит, что отметка расписания прошла, пока он не работал (перезагрузка компьютера), плановая выгрузка начинается сразу. Время последней плановой выгрузки хранится в `agent_state` (`etl.last_schedule_tick_utc`). Перезапуск внутри того же часа, когда выгрузка уже была, лишней выгрузки не вызывает. В журнале: `ETL_SCHEDULE … Reason=missed_slot`.
- `Etl.RedoInterruptedScheduledRun` (по умолчанию `true`) — если плановая выгрузка была прервана (перезагрузка во время чтения, отправка пакета, которую ERP не сохранил) и агент закрыл её сам, работа повторяется сразу, а не в следующую отметку. Не чаще одного раза между двумя отметками расписания: повторное прерывание ждёт часов. В журнале: `ETL_SCHEDULE_REDO`, `ETL_SCHEDULE_REDO_SKIPPED`.
- `Etl.MaxConcurrentBatchUploads` — независимый предел параллельной доставки batch.
- `Storage.MaxSpoolBytes`, `MaxSqliteBytes`, `MaxBatchCompressedBytes` — backpressure и диагностические пределы локального хранения.

Пример ETL-сущности:

```json
{
  "entityCode": "counterparties",
  "odataPath": "Catalog_Контрагенты",
  "keyField": "Ref_Key",
  "updatedAtField": null,
  "deletedField": "DeletionMark",
  "select": [
    "Ref_Key",
    "DataVersion",
    "DeletionMark",
    "Code",
    "Description",
    "НаименованиеПолное",
    "ВидКонтрагента",
    "Покупатель",
    "Поставщик"
  ],
  "syncMode": "manual_only",
  "pageSize": 500,
  "overlapMinutes": 10,
  "schemaVersion": 1,
  "oDataVersion": 3,
  "enabled": true
}
```

Клиент автоматически включает `keyField`/`keyFields`, `updatedAtField` и `deletedField` в `$select`, поддерживает OData v3/v4, составные ключи, `Edm.DateTime`/`Edm.DateTimeOffset`, `@odata.nextLink`, `odata.nextLink`, `d.results`, `__next` и безопасный `$skip` fallback.

Для сущности без даты изменения чтение выполняется полным ограниченным страницами проходом с идемпотентным upsert в ERP. Сущности `manual_only` автоматически исключаются из почасового запуска и доступны через ручной полный импорт или `reload_entity`.

Для составного ключа сохраняется совместимый `keyField`, а полный ключ задаётся отдельно, например: `"keyFields": ["Ref_Key", "LineNumber"]`. Для временного поля OData v3 типа `Edm.DateTime` укажите `"updatedAtEdmType": "Edm.DateTime"`.

Фактические рекомендации для исследованной базы 1С приведены в [odata-dataset-mapping.md](odata-dataset-mapping.md).

### Учётные записи 1С

Службе нужны две учётные записи 1С. Каждая хранится в DPAPI под своим именем секрета:

| Настройка | Для чего | Роли 1С |
|---|---|---|
| `OneC:CredentialSecretName` (по умолчанию `onec-main`) | OData, `health`, `identity` | только чтение: `ERPIntegration_ODataRead` |
| `OneC:CommandCredentialSecretName` (например, `onec-command`) | `commands/execute` и `commands/{id}` | `ERPIntegration_CommandWrite` + `БазовыеПраваБСП` |

`Commands:TestHoldProbeResultSeconds` (по умолчанию 0) — только для проверки повторной доставки на stage: откладывает первую доставку результата `integration_probe` на N секунд (не больше 600). Действует только при `OneC:SourceBinding:Environment = test`. После проверки верните 0.

Если `CommandCredentialSecretName` не задан, команды идут под учётной записью OData, как до E5. При запуске служба тогда пишет предупреждение `ONEC_SINGLE_CREDENTIAL`. Эта учётная запись должна иметь право записи, поэтому для рабочей установки задайте отдельную.

Перед запуском:

```powershell
ErpOnecAgent.exe --store-onec-credential
ErpOnecAgent.exe --store-onec-credential --purpose command
ErpOnecAgent.exe --validate-config
ErpOnecAgent.exe --test-erp
ErpOnecAgent.exe --test-onec
```

### Сертификат агента для mTLS

ERP принимает самоподписанный клиентский сертификат агента: ERP регистрирует его отпечаток.
Сертификат создаётся на машине агента в PowerShell, запущенном от администратора:

```powershell
.\installer\powershell\new-agent-certificate.ps1 -AgentId <agentId> -OutputDirectory C:\temp\agent-cert -GrantServiceAccess
```

Что делает скрипт:
- создаёт ключ RSA 3072 без права экспорта в `LocalMachine\My`, назначение — проверка
  подлинности клиента, срок — 2 года;
- с `-GrantServiceAccess` даёт виртуальной учётной записи службы `NT SERVICE\ErpOnecAgent`
  право чтения закрытого ключа;
- пишет **только публичный** сертификат `agent-<agentId>.pem` и выводит отпечатки.

Дальше:
- отправьте в ERP файл `.pem`, а также `agentId` и `siteId`;
- в `Erp:ClientCertificateThumbprint` укажите выведенный отпечаток SHA-1.

Закрытый ключ машину не покидает.

## Логирование (`AgentLogging`)

Журнал — JSON-строки в `{Agent:DataDirectory}\logs\agent-YYYYMMDD.json`. Настройки в разделе `AgentLogging`: поставочные значения
в `appsettings.json`, свои значения площадки — в файле площадки.

| Ключ | По умолчанию | Смысл |
|---|---|---|
| `MinimumLevel` | `Debug` | Общий уровень: `Verbose`/`Trace`, `Debug`, `Information`, `Warning`, `Error`, `Fatal` |
| `Overrides` | `Microsoft`, `System.Net.Http`, `Polly` = `Warning` | Свой уровень для шумных источников |
| `ConsoleMinimumLevel` | `Information` | Уровень консоли (при запуске не службой) |
| `FileSizeLimitMegabytes` | `50` | При достижении размера начинается новый файл `agent-YYYYMMDD_001.json` |
| `RetainedFileCountLimit` | `100` | Сколько файлов хранится максимум |
| `RetainedDays` | `30` | Файлы старше удаляются |

- **Ротация:** новый файл каждый день и при достижении размера; старые удаляются по числу и сроку.
  Объём журнала ограничен: не больше `RetainedFileCountLimit × FileSizeLimitMegabytes`.
- **Смена уровня без перезапуска:** `MinimumLevel` и `Overrides` можно поменять в файле площадки. Агент перечитывает их каждые
  30 с и пишет `LOG_LEVEL_CHANGED`. Размер, срок хранения и новые источники в `Overrides` применяются при перезапуске.
- **При старте:** записи `AGENT_START` и `LOGGING` фиксируют версию, файл площадки и действующие уровни.
- **На уровне `Debug`:**
  - каждый HTTP-запрос к ERP и 1С (`HTTP <метод> <хост/путь?запрос> -> <статус> in <мс>, <байт>, X-Request-Id=…`), без заголовков и тел;
  - решения агента: `COMMAND_LEASED`, `COMMAND_EXECUTING`, `COMMAND_PASS_DONE`, `HEARTBEAT_SENT`.

  Пароли и строки данных в журнал не попадают.
- **Ориентир объёма:** при `Debug` на stage несколько МБ в сутки (ежечасная выгрузка, long-poll каждые 25 с). Когда работа станет
  стабильной, достаточно `Information`.

