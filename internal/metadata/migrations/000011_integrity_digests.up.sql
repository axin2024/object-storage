ALTER TABLE blocks ADD COLUMN last_mismatch_attempt BIGINT UNSIGNED;

ALTER TABLE block_checks ADD COLUMN observed_mismatches JSON;
