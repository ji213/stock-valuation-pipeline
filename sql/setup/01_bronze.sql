-- One-time setup for the bronze layer. Safe to rerun.
CREATE SCHEMA IF NOT EXISTS workspace.bronze
COMMENT 'Data as received from the source';

CREATE VOLUME IF NOT EXISTS workspace.bronze.landing
COMMENT 'Original API downloads, unchanged';
