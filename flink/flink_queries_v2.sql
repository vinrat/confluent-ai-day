-- =============================================
-- RevenueOS Flink SQL v2 — Updated for support.tickets.v2
-- =============================================
-- Run these queries in Confluent Cloud Flink SQL Workspace
-- Updated to use support.tickets.v2 topic with clean schema

-- =============================================
-- STEP 1: Create source tables (if not auto-created by Schema Registry)
-- =============================================
-- Note: If topics are registered in Schema Registry with schemas,
-- Flink will auto-create these tables. If not, create manually:

/*
CREATE TABLE `support.tickets.v2` (
  customer_id STRING,
  name STRING,
  email STRING,
  company STRING,
  plan STRING,
  mrr DOUBLE,
  event_type STRING,
  ticket_id STRING,
  subject STRING,
  severity STRING,
  `timestamp` STRING,
  event_time AS TO_TIMESTAMP(`timestamp`),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'support.tickets.v2',
  'properties.bootstrap.servers' = 'pkc-921jm.us-east-2.aws.confluent.cloud:9092',
  'properties.security.protocol' = 'SASL_SSL',
  'properties.sasl.mechanism' = 'PLAIN',
  'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.plain.PlainLoginModule required username="<API_KEY>" password="<API_SECRET>";',
  'format' = 'json'
);
*/

-- =============================================
-- STEP 2: Unified View with support.tickets.v2
-- =============================================
CREATE VIEW unified_events_v2 AS
SELECT customer_id, name, event_type, severity,
       CAST(NULL AS DOUBLE) as amount,
       CAST(NULL AS STRING) as reason,
       subject, 
       TO_TIMESTAMP(`timestamp`) as event_time
FROM `support.tickets.v2`
UNION ALL
SELECT customer_id, name, event_type,
       CAST(NULL AS STRING) as severity,
       amount, reason,
       CAST(NULL AS STRING) as subject,
       TO_TIMESTAMP(`timestamp`) as event_time
FROM `payments.events`
UNION ALL
SELECT customer_id, name, event_type,
       CAST(NULL AS STRING) as severity,
       cart_value as amount,
       CAST(NULL AS STRING) as reason,
       CAST(NULL AS STRING) as subject,
       TO_TIMESTAMP(`timestamp`) as event_time
FROM `orders.events`
UNION ALL
SELECT customer_id, name, event_type,
       CAST(NULL AS STRING) as severity,
       CAST(NULL AS DOUBLE) as amount,
       CAST(NULL AS STRING) as reason,
       campaign as subject,
       TO_TIMESTAMP(`timestamp`) as event_time
FROM `email.engagement`;

-- =============================================
-- STEP 3: Risk Scoring (10-second windows for real-time demo)
-- =============================================
-- Main risk scoring job using support.tickets.v2
INSERT INTO `customer.risk.scores`
SELECT
    customer_id,
    ANY_VALUE(name) AS customer_name,
    COUNT(CASE WHEN event_type = 'email_unsubscribe' THEN 1 END) AS email_unsubs,
    COUNT(CASE WHEN event_type = 'payment_failed' THEN 1 END) AS payment_failures,
    COUNT(CASE WHEN event_type = 'support_ticket' THEN 1 END) AS ticket_count,
    COUNT(CASE WHEN event_type = 'cart_abandoned' THEN 1 END) AS cart_abandoned,
    COLLECT(event_type) AS event_types,
    CASE
        WHEN COUNT(CASE WHEN event_type = 'payment_failed' THEN 1 END) >= 1
             AND COUNT(CASE WHEN event_type = 'support_ticket' THEN 1 END) >= 1 THEN 'CRITICAL'
        WHEN COUNT(CASE WHEN event_type = 'support_ticket' AND severity IN ('high', 'critical') THEN 1 END) >= 2 THEN 'HIGH'
        WHEN COUNT(CASE WHEN event_type = 'payment_failed' THEN 1 END) >= 1 THEN 'HIGH'
        WHEN COUNT(CASE WHEN event_type = 'support_ticket' THEN 1 END) >= 2 THEN 'HIGH'
        WHEN COUNT(CASE WHEN event_type = 'email_unsubscribe' THEN 1 END) >= 1 THEN 'MEDIUM'
        WHEN COUNT(CASE WHEN event_type = 'cart_abandoned' THEN 1 END) >= 1 THEN 'MEDIUM'
        ELSE 'LOW'
    END AS risk_level,
    CAST(window_start AS STRING) AS window_start,
    CAST(window_end AS STRING) AS window_end
FROM TABLE(TUMBLE(TABLE unified_events_v2, DESCRIPTOR(event_time), INTERVAL '10' SECOND))
WHERE customer_id IS NOT NULL
GROUP BY customer_id, window_start, window_end
HAVING COUNT(*) > 0;

-- =============================================
-- STEP 4: Support Ticket Summary (5-minute windows)
-- =============================================
-- Aggregated ticket summaries from support.tickets.v2 only
INSERT INTO `support.tickets.summary`
SELECT
    CAST('ticket-summary' AS STRING) AS summary_key,
    COUNT(*) AS ticket_count,
    LISTAGG(CONCAT(name, ': ', subject), ' | ') AS subjects,
    ARRAY_AGG(DISTINCT severity) AS severities,
    ARRAY_AGG(DISTINCT customer_id) AS affected_customers,
    COUNT(DISTINCT customer_id) AS unique_customers,
    CAST(window_start AS STRING) AS window_start,
    CAST(window_end AS STRING) AS window_end
FROM TABLE(TUMBLE(TABLE `support.tickets.v2`, DESCRIPTOR(TO_TIMESTAMP(`timestamp`)), INTERVAL '5' MINUTE))
WHERE subject IS NOT NULL AND subject <> ''
GROUP BY window_start, window_end
HAVING COUNT(*) > 0;

-- =============================================
-- STEP 5: Customer Journey Sessions (support.tickets.v2 focus)
-- =============================================
-- Session-based analysis for ticket escalation patterns
CREATE VIEW ticket_escalation_sessions AS
SELECT
    customer_id,
    COUNT(*) AS tickets_in_session,
    COUNT(CASE WHEN severity IN ('high', 'critical') THEN 1 END) AS high_severity_count,
    LISTAGG(subject, ' | ') AS session_subjects,
    MIN(TO_TIMESTAMP(`timestamp`)) AS session_start,
    MAX(TO_TIMESTAMP(`timestamp`)) AS session_end,
    TIMESTAMPDIFF(MINUTE, 
        MIN(TO_TIMESTAMP(`timestamp`)), 
        MAX(TO_TIMESTAMP(`timestamp`))
    ) AS session_duration_minutes
FROM TABLE(
    SESSION(TABLE `support.tickets.v2`, DESCRIPTOR(TO_TIMESTAMP(`timestamp`)), INTERVAL '30' MINUTE)
)
WHERE customer_id IS NOT NULL
GROUP BY customer_id, session_start, session_end
HAVING COUNT(*) >= 2;  -- Only sessions with multiple tickets

-- =============================================
-- STEP 6: Enhanced Customer Profiles (including ticket patterns)
-- =============================================
-- Materialized customer state with ticket insights
INSERT INTO `customer.profiles`
SELECT
    customer_id,
    ANY_VALUE(name) AS name,
    ANY_VALUE(email) AS email,
    ANY_VALUE(company) AS company,
    ANY_VALUE(plan) AS plan,
    ANY_VALUE(mrr) AS mrr,
    COUNT(*) AS total_events,
    COUNT(CASE WHEN event_type = 'payment_failed' THEN 1 END) AS lifetime_payment_failures,
    COUNT(CASE WHEN event_type = 'support_ticket' THEN 1 END) AS lifetime_tickets,
    COUNT(CASE WHEN event_type = 'support_ticket' AND severity IN ('high', 'critical') THEN 1 END) AS high_priority_tickets,
    MAX(event_time) AS last_activity,
    CASE
        WHEN COUNT(CASE WHEN event_type = 'payment_failed' THEN 1 END) >= 2 THEN 'CRITICAL'
        WHEN COUNT(CASE WHEN event_type = 'support_ticket' AND severity IN ('high', 'critical') THEN 1 END) >= 2 THEN 'HIGH'
        WHEN COUNT(CASE WHEN event_type = 'support_ticket' THEN 1 END) >= 3 THEN 'MEDIUM'
        ELSE 'LOW'
    END AS overall_risk_level,
    CURRENT_TIMESTAMP AS updated_at
FROM unified_events_v2
WHERE customer_id IS NOT NULL
GROUP BY customer_id;

-- =============================================
-- STEP 7: Real-time Ticket Velocity Tracking
-- =============================================
-- Measures how quickly customers escalate from first ticket to high severity
CREATE VIEW ticket_velocity_analysis AS
SELECT
    customer_id,
    ANY_VALUE(name) AS customer_name,
    COUNT(*) AS total_tickets,
    MIN(TO_TIMESTAMP(`timestamp`)) AS first_ticket_time,
    MIN(CASE WHEN severity IN ('high', 'critical') 
        THEN TO_TIMESTAMP(`timestamp`) END) AS first_high_severity_time,
    TIMESTAMPDIFF(MINUTE,
        MIN(TO_TIMESTAMP(`timestamp`)),
        MIN(CASE WHEN severity IN ('high', 'critical') 
            THEN TO_TIMESTAMP(`timestamp`) END)
    ) AS minutes_to_escalation,
    CASE
        WHEN TIMESTAMPDIFF(MINUTE,
            MIN(TO_TIMESTAMP(`timestamp`)),
            MIN(CASE WHEN severity IN ('high', 'critical') 
                THEN TO_TIMESTAMP(`timestamp`) END)
        ) <= 30 THEN 'RAPID_ESCALATION'
        WHEN TIMESTAMPDIFF(MINUTE,
            MIN(TO_TIMESTAMP(`timestamp`)),
            MIN(CASE WHEN severity IN ('high', 'critical') 
                THEN TO_TIMESTAMP(`timestamp`) END)
        ) <= 180 THEN 'MODERATE_ESCALATION'
        ELSE 'SLOW_ESCALATION'
    END AS escalation_speed
FROM TABLE(TUMBLE(TABLE `support.tickets.v2`, DESCRIPTOR(TO_TIMESTAMP(`timestamp`)), INTERVAL '1' HOUR))
WHERE customer_id IS NOT NULL
GROUP BY customer_id, window_start, window_end
HAVING COUNT(*) >= 2 
   AND MIN(CASE WHEN severity IN ('high', 'critical') 
           THEN TO_TIMESTAMP(`timestamp`) END) IS NOT NULL;

-- =============================================
-- QUERIES TO RUN IN ORDER:
-- =============================================
-- 1. First, run STEP 2 (unified_events_v2 view)
-- 2. Then run STEP 3 (risk scoring INSERT)
-- 3. Then run STEP 4 (ticket summary INSERT) 
-- 4. Optionally run STEP 5-7 for advanced analytics
--
-- Each INSERT statement creates a continuous job in Flink.
-- Views are created instantly but INSERTs run continuously.