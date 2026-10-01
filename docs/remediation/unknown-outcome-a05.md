# A05 — неизвестный исход отправки пакета, проверенный в ERP

**Решение пользователя 2026-10-01** («Автоматизировать») после stage-run `d8975893` (30.09 22:53 UTC): ERP пересоздавал
backend, прокси 10–40 с отдавал 502; одна загрузка пакета получила 502 → по O2 run `blocked / UPLOAD_OUTCOME_UNKNOWN`.
Такой run держит ключ расписания, и плановая выгрузка стояла до ручного R1. ERP (agent-bridge to-onec/0066): пакет, которого
нет в `GET etl/batches`, безопасно отправить снова — ERP примет его как новый; выкладки backend будут и дальше, не
согласованные с расписанием.

## Поведение

`EtlUnknownOutcomeWorker`, раз в минуту, для каждого неразрешённого run `blocked / UPLOAD_OUTCOME_UNKNOWN`:

1. берёт пакеты run, которые хоть раз отправлялись (`GetUnacknowledgedRunBatchesAsync`, `SendAttempts > 0`);
2. спрашивает ERP о каждом (`GetBatchStatusAsync` = `GET etl/batches/{id}`);
3. **ни один не сохранён** → `RecoverVerifiedUnknownOutcomeRunAsync`: тот же путь, что A04, в одном коммите —
   R1 retry оператором `agent:auto-verify` с verification «GET etl/batches — none of the N sent batch(es) is stored at ERP (ids)»,
   ручной job ставится заново (цепочка ограничена `Etl:MaxAutoRecoveries`, причина `UPLOAD_OUTCOME_UNKNOWN` в lineage),
   у планового run освобождается ключ расписания; если ERP знает run (ACK или доставленный результат команды), ставится
   закрывающий complete (A04b);
4. **запрос не удался** (ERP недоступен) → ничего не меняется, следующий проход спрашивает снова;
5. **пакет сохранён** → run остаётся оператору (R1), одна ошибка `ETL_UNKNOWN_OUTCOME_STORED`.

Внутри коммита повторно проверяется, что run всё ещё `blocked / UPLOAD_OUTCOME_UNKNOWN` и не разрешён; R1-предусловия
(нет admitted-попыток, нет `uploading`, нет claims и живого job) прежние. `Etl:MaxAutoRecoveries = 0` выключает и A04, и A05.
O2 не ослаблен: пакет не отправляется повторно, пока ERP явно не ответил, что его нет.

## Тесты

`EtlUnknownOutcomeA05Tests` (5): 502 → не сохранён → разрешён и поставлен заново; ERP недоступен → ждёт и разрешает на
следующем проходе; пакет сохранён → оператору; плановый run → ключ расписания свободен; run с другой причиной блокировки
не трогается.
