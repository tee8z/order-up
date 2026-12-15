-- Rename legacy delivery tracking tables and settings key to order_up_*.
ALTER TABLE yard_delivery_prs RENAME TO order_up_delivery_prs;
ALTER TABLE yard_delivery_poll RENAME TO order_up_delivery_poll;
INSERT OR IGNORE INTO settings (key, value)
SELECT 'order_up_board', value FROM settings WHERE key = 'yard_board';
DELETE FROM settings WHERE key = 'yard_board';
