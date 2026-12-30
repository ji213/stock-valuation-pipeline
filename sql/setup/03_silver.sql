-- One-time setup for the silver layer. Safe to rerun.
CREATE SCHEMA IF NOT EXISTS workspace.silver
COMMENT 'Cleaned, standardized and adjusted data';
