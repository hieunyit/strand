-- Colour theme preference per user: auto follows the operating system.
ALTER TABLE users ADD COLUMN theme text NOT NULL DEFAULT 'auto'
    CONSTRAINT users_theme_check CHECK (theme IN ('auto', 'light', 'dark'));
