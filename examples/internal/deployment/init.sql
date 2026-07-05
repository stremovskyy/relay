-- DEVELOPMENT ONLY. Production uses independently managed credentials/DBs.
CREATE DATABASE IF NOT EXISTS banker;
CREATE DATABASE IF NOT EXISTS receipts;
CREATE DATABASE IF NOT EXISTS notifier;
CREATE USER IF NOT EXISTS 'banker'@'%' IDENTIFIED BY 'local-banker-only';
CREATE USER IF NOT EXISTS 'receipts'@'%' IDENTIFIED BY 'local-receipts-only';
CREATE USER IF NOT EXISTS 'notifier'@'%' IDENTIFIED BY 'local-notifier-only';
GRANT SELECT, INSERT, UPDATE ON banker.* TO 'banker'@'%';
GRANT SELECT, INSERT, UPDATE ON receipts.* TO 'receipts'@'%';
GRANT SELECT, INSERT, UPDATE ON notifier.* TO 'notifier'@'%';

USE banker;
SOURCE /relay-schema.sql

USE receipts;
SOURCE /relay-schema.sql

USE notifier;
SOURCE /relay-schema.sql
