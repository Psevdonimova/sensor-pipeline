ALTER TABLE raw_measurement ADD COLUMN message_id VARCHAR(36);
CREATE UNIQUE INDEX uq_raw_measurement_message_id ON raw_measurement (message_id);