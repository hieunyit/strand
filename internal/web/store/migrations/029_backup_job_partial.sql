-- A run whose backup completed but whose copy to the replication repository failed is "partial".
ALTER TABLE backup_jobs DROP CONSTRAINT backup_jobs_last_run_status_check;
ALTER TABLE backup_jobs ADD CONSTRAINT backup_jobs_last_run_status_check
    CHECK (last_run_status IN ('', 'running', 'succeeded', 'failed', 'cancelled', 'interrupted', 'missed', 'partial'));
