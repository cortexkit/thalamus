-- Retirement looks up receipts by host session as well as by runner delivery ID.
-- Index the host session so the lookup doesn't scan every receipt under the writer lock.
CREATE INDEX IF NOT EXISTS harness_delivery_session ON harness_delivery(session);
