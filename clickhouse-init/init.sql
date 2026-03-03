CREATE TABLE page_views_raw
(
    event_date      Date           DEFAULT today(),
    event_time      DateTime64(3, 'UTC'),
    page_id         String,
    user_id         String,
    duration_ms     UInt32,
    user_agent      String,
    ip_address      IPv6,
    region          LowCardinality(String),
    is_bounce       UInt8,
    kafka_offset    Int64,
    kafka_partition Int32,
    processed_time  DateTime       DEFAULT now()
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, page_id, user_id)
TTL event_date + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;

CREATE TABLE page_views_agg_minute
(
    window_start    DateTime,
    page_id         String,
    view_count      AggregateFunction(sum, UInt64),
    total_duration  AggregateFunction(sum, UInt64),
    unique_users    AggregateFunction(uniq, String),
    bounce_count    AggregateFunction(sum, UInt64)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, page_id)
TTL window_start + INTERVAL 7 DAY;

CREATE TABLE page_views_agg_hour
(
    window_start    DateTime,
    page_id         String,
    view_count      AggregateFunction(sum, UInt64),
    total_duration  AggregateFunction(sum, UInt64),
    unique_users    AggregateFunction(uniq, String),
    bounce_count    AggregateFunction(sum, UInt64)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, page_id);

CREATE TABLE processing_errors
(
    error_time      DateTime64(3, 'UTC'),
    raw_message     String,
    error_reason    String,
    kafka_offset    Int64,
    kafka_partition Int32
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(error_time)
ORDER BY (error_time);

CREATE TABLE page_views_raw_errors_buffer
(
    event_time      DateTime64(3, 'UTC') DEFAULT now(),
    raw_message     String,
    kafka_offset    Int64,
    kafka_partition Int32
) ENGINE = MergeTree()
ORDER BY (event_time)
TTL event_time + INTERVAL 1 DAY;

CREATE MATERIALIZED VIEW page_views_raw_to_minute
TO page_views_agg_minute
AS
SELECT
    toStartOfMinute(event_time)      AS window_start,
    page_id,
    sumState(toUInt64(1))            AS view_count,
    sumState(toUInt64(duration_ms))  AS total_duration,
    uniqState(user_id)               AS unique_users,
    sumState(toUInt64(is_bounce))    AS bounce_count
FROM page_views_raw
GROUP BY window_start, page_id;

CREATE MATERIALIZED VIEW page_views_minute_to_hour
TO page_views_agg_hour
AS
SELECT
    toStartOfHour(window_start)                     AS window_start,
    page_id,
    sumMergeState(view_count)                       AS view_count,
    sumMergeState(total_duration)                   AS total_duration,
    uniqMergeState(unique_users)                    AS unique_users,
    sumMergeState(bounce_count)                     AS bounce_count
FROM page_views_agg_minute
GROUP BY window_start, page_id;

CREATE MATERIALIZED VIEW errors_mv
TO processing_errors
AS
SELECT
    now()           AS error_time,
    raw_message,
    'validation_error' AS error_reason,
    kafka_offset,
    kafka_partition
FROM page_views_raw_errors_buffer
WHERE raw_message != '';
