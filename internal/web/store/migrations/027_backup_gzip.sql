-- gzip compression for managed backups: an unencrypted gzip payload is stored as a standard .gz file (format
-- gzip); an encrypted one is an sbk1 stream with gzip inside.
ALTER TABLE backups DROP CONSTRAINT backups_format_check;
ALTER TABLE backups ADD CONSTRAINT backups_format_check CHECK (format IN ('raw', 'sbk1', 'gzip'));
ALTER TABLE backups DROP CONSTRAINT backups_compression_check;
ALTER TABLE backups ADD CONSTRAINT backups_compression_check CHECK (compression IN ('', 'zstd', 'gzip'));
