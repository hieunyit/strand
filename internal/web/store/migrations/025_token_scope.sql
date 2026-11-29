-- API tokens v2: a description, a role cap (the token acts with the lower of the user's role and this role;
-- '' = the user's role, as tokens created before this migration), an expiry (NULL = never, only for tokens
-- created before this migration), the address of the last use and who created the token.
ALTER TABLE user_tokens
    ADD COLUMN description  text        NOT NULL DEFAULT '',
    ADD COLUMN role         text        NOT NULL DEFAULT '' CHECK (role IN ('', 'admin', 'operator', 'viewer')),
    ADD COLUMN expires_at   timestamptz,
    ADD COLUMN last_used_ip text        NOT NULL DEFAULT '',
    ADD COLUMN created_by   text        NOT NULL DEFAULT '';
CREATE INDEX user_tokens_active_idx ON user_tokens (user_id) WHERE revoked_at IS NULL;
