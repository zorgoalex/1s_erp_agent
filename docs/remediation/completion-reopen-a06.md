# A06 — завершение run после долгого простоя ERP

**Решение пользователя 2026-10-01** («да») после разбора поведения при потере связи с ERP. Слабое место: если ERP недоступен в
момент, когда все пакеты run уже приняты, `complete` повторяется 20 раз с паузой до 10 мин (~2,5 ч), затем run блокируется
`COMPLETION_ATTEMPTS_EXHAUSTED` до ручного R1, и ключ расписания стоит.

ERP (agent-bridge to-onec/0073):
- повтор `complete` тем же телом безопасен в любой момент — 204, если уже принят;
- другое тело — 409 `RUN_COMPLETION_CONFLICT` (окончательно);
- run закрыт у ERP (abandon через 24 ч от первого пакета или смена поколения) — 409 `RUN_GENERATION_CLOSED`;
- journal удалён — 409 `RUN_UNKNOWN`; оба окончательны, работу переделывает следующая выгрузка.

## Поведение

`EtlCompletionRecoveryWorker`, раз в минуту:
1. **`COMPLETION_ATTEMPTS_EXHAUSTED`** — `ReopenExhaustedCompletionAsync`. Только если:
   - все пакеты run подтверждены, сохранённый complete есть;
   - ERP ответил агенту **после** блокировки (`AgentRuntimeState.LastErpSuccessAtUtc` > `finished_at_utc`);
   - run переоткрывался меньше `Etl:MaxCompletionReopens` раз (по умолчанию 3; 0 — выключено).

   Run возвращается в `completing` как повторный claim (`completion_attempt_count = 1`): обычный completion worker перепроверяет
   сохранённое тело и отправляет его байт в байт с новым бюджетом попыток.
2. **`RUN_GENERATION_CLOSED` / `RUN_UNKNOWN` на complete** — `ResolveClosedAtErpRunAsync`: R1 abandon оператором
   `agent:erp-closed`. Ничего не отправляется и не ставится заново, watermark не двигаются; плановый ключ освобождается.

Миграция `017_etl_completion_reopen.sql`: `etl_runs.completion_reopen_count` (аддитивно, схема v17).

## Тесты

`EtlFinalizeStorageTests` (+6):
- переоткрытие только после ответа ERP, повтор тех же байт, run `succeeded`, job `finished`;
- ограничение числа переоткрытий;
- `RUN_GENERATION_CLOSED` и `RUN_UNKNOWN` → abandon без повторной отправки;
- обработчик переоткрывает только после ответа ERP.
