-- Reverse migration 0003 back to baseline table and settings names.
ALTER TABLE order_up_delivery_prs RENAME TO yard_delivery_prs;
ALTER TABLE order_up_delivery_poll RENAME TO yard_delivery_poll;
INSERT OR IGNORE INTO settings (key, value)
SELECT 'yard_board', value FROM settings WHERE key = 'order_up_board';
DELETE FROM settings WHERE key = 'order_up_board';
