-- 017_etl_completion_reopen.sql
-- A06 (user decision 2026-10-01). 001-016 are immutable. Additive only.
--
-- etl_runs.completion_reopen_count — how many times a run blocked COMPLETION_ATTEMPTS_EXHAUSTED
--   (its complete could not reach ERP within the attempt budget, e.g. an ERP outage longer than
--   ~2.5 h) was reopened for completion after ERP became reachable again. A reopen replays the
--   same stored complete bytes; the count bounds the cycles (Etl:MaxCompletionReopens).
ALTER TABLE etl_runs ADD COLUMN completion_reopen_count INTEGER NOT NULL DEFAULT 0;
