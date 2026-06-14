CREATE TABLE IF NOT EXISTS device_type (
    id INTEGER PRIMARY KEY,
    type_code VARCHAR(64) NOT NULL UNIQUE,
    type_name VARCHAR(128) NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_device_type_code ON device_type(type_code);

