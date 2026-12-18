-- Authenticated webhook receipts live on the event itself. Scan only the
-- sending route's recent deliveries while holding the committee head lock.
CREATE INDEX events_trigger_time_idx ON events (committee, from_addr, ts)
    WHERE from_addr GLOB 'trigger::*';
