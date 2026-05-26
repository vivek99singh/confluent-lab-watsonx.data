-- ===============================
-- Flink SQL Statements for watsonx.data Workshop
-- ===============================
-- Run these in the Confluent Cloud Flink SQL Workspace (Streaming mode)
-- Prerequisites: CDC connector running, data generator producing events

-- ===============================
-- Step 1: Configure CDC topics for upsert mode
-- ===============================

ALTER TABLE `riverhotel.cdc.customer` SET ('changelog.mode' = 'upsert');
ALTER TABLE `riverhotel.cdc.hotel` SET ('changelog.mode' = 'upsert');

-- ===============================
-- Step 2: Denormalized Hotel Bookings (regular join)
-- ===============================
-- Note: Uses regular JOIN instead of temporal join because the CDC topic
-- primary key is on `key` (Kafka message key) not `email`.
-- For temporal joins, the CDC connector must be configured to use `email`
-- as the Kafka message key.

SET 'client.statement-name' = 'denormalized-hotel-bookings';

CREATE TABLE denormalized_hotel_bookings (
  PRIMARY KEY (`booking_id`) NOT ENFORCED
) WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact'
) AS
SELECT
  b.`booking_id`,
  h.`hotel_id`,
  h.`name` AS `hotel_name`,
  h.`description` AS `hotel_description`,
  h.`category` AS `hotel_category`,
  h.`city` AS `hotel_city`,
  h.`country` AS `hotel_country`,
  b.`price` AS `booking_amount`,
  b.`occupants` AS `guest_count`,
  b.`created_at` AS `booking_date`,
  b.`check_in`,
  b.`check_out`,
  c.`email` AS `customer_email`,
  c.`first_name` AS `customer_first_name`,
  c.`rewards_points` AS `customer_rewards_points`
FROM `bookings` b
  JOIN `riverhotel.cdc.customer` AS c
    ON c.`email` = b.`customer_email`
  JOIN `riverhotel.cdc.hotel` AS h
    ON h.`hotel_id` = b.`hotel_id`;

-- ===============================
-- Step 3: Reviews Passthrough
-- ===============================
-- Sentiment analysis is done later by the AI agent (Gemini/watsonx.ai)
-- instead of Flink AI_SENTIMENT (requires Advanced package).

SET 'client.statement-name' = 'hotel-reviews-passthrough';

CREATE TABLE reviews_with_sentiment (
  PRIMARY KEY (`review_id`) NOT ENFORCED
) WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact'
) AS
SELECT
  `review_id`,
  `hotel_id`,
  `review_rating`,
  `review_text`,
  `created_at`
FROM `reviews`;
