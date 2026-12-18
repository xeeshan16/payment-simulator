-- W3C trace context of the request that wrote the event, published as a Kafka
-- header so a trace continues across the outbox. NULL when the request carried
-- none, or the event came from a background job such as hold expiry.
ALTER TABLE outbox_events ADD COLUMN traceparent TEXT;
