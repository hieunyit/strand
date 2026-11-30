-- Step-by-step log of each backup run (capped by the runner), shown with the run in the console and API.
-- A run whose process died (crash, restart) is closed as interrupted when the job is recovered.
ALTER TABLE backup_runs ADD COLUMN log text NOT NULL DEFAULT '';
ALTER TABLE backup_runs DROP CONSTRAINT backup_runs_status_check;
ALTER TABLE backup_runs ADD CONSTRAINT backup_runs_status_check
    CHECK (status IN ('running', 'success', 'failed', 'cancelled', 'missed', 'partial', 'interrupted'));
