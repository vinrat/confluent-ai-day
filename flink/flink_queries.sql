-- =============================================
-- RevenueOS Flink SQL — Running in Confluent Cloud
-- =============================================
-- These queries run in Confluent Cloud Flink SQL Workspace.
-- Source topics have JSON Schemas registered in Schema Registry.
-- Flink auto-discovers table schemas from Schema Registry.

-- =============================================
-- STEP 1: Unified View (UNION ALL source topics)
-- =============================================
CREATE VIEW unified_events AS
SELECT customer_id, name, event_type, severity,
       CAST(NULL AS DOUBLE) as amount,
       CAST(NULL AS STRING) as reason,
       subject, `$rowtime` as row_time
FROM `support.tickets.v3`
UNION ALL
SELECT customer_id, name, event_type,
       CAST(NULL AS STRING) as severity,
       amount, reason,
       CAST(NULL AS STRING) as subject,
       `$rowtime` as row_time
FROM `payments.events`
UNION ALL
SELECT customer_id, name, event_type,
       CAST(NULL AS STRING) as severity,
       cart_value as amount,
       CAST(NULL AS STRING) as reason,
       CAST(NULL AS STRING) as subject,
       `$rowtime` as row_time
FROM `orders.events`
UNION ALL
SELECT customer_id, name, event_type,
       CAST(NULL AS STRING) as severity,
       CAST(NULL AS DOUBLE) as amount,
       CAST(NULL AS STRING) as reason,
       campaign as subject,
       `$rowtime` as row_time
FROM `email.engagement`;

-- =============================================
-- STEP 2: Risk Scoring (Tumbling Window — 10 seconds for real-time demo)
-- =============================================
-- Primary risk scoring job: computes per-customer risk in fast windows
-- Writes to customer.risk.scores topic consumed by AI agents
INSERT INTO `customer.risk.scores`
SELECT
    CAST(customer_id AS BYTES) AS key,
    customer_id,
    COUNT(CASE WHEN event_type = 'email_unsubscribe' THEN 1 END) AS email_unsubs,
    COUNT(CASE WHEN event_type = 'payment_failed' THEN 1 END) AS payment_failures,
    CASE
        WHEN COUNT(CASE WHEN event_type = 'payment_failed' THEN 1 END) >= 1
             AND COUNT(CASE WHEN event_type = 'support_ticket' THEN 1 END) >= 1 THEN 'CRITICAL'
        WHEN COUNT(CASE WHEN event_type = 'support_ticket' AND severity = 'high' THEN 1 END) >= 2 THEN 'HIGH'
        WHEN COUNT(CASE WHEN event_type = 'email_unsubscribe' THEN 1 END) >= 1 THEN 'MEDIUM'
        ELSE 'LOW'
    END AS risk_level,
    COUNT(CASE WHEN event_type = 'support_ticket' THEN 1 END) AS ticket_count,
    CAST(window_start AS STRING) AS window_start,
    CAST(window_end AS STRING) AS window_end
FROM TABLE(TUMBLE(TABLE unified_events, DESCRIPTOR(row_time), INTERVAL '10' SECOND))
GROUP BY customer_id, window_start, window_end;

-- =============================================
-- STEP 3: Session Window — Customer Journey Detection
-- =============================================
-- Groups events into "sessions" — a session ends after 30s of inactivity.
-- This detects "bursts" of churn signals (e.g., 3 events in 10 seconds = high urgency).
CREATE VIEW customer_sessions AS
SELECT
    customer_id,
    COUNT(*) AS events_in_session,
    COUNT(CASE WHEN event_type = 'payment_failed' THEN 1 END) AS session_failures,
    COUNT(CASE WHEN event_type = 'support_ticket' THEN 1 END) AS session_tickets,
    MIN(row_time) AS session_start,
    MAX(row_time) AS session_end
FROM TABLE(
    SESSION(TABLE unified_events, DESCRIPTOR(row_time), INTERVAL '30' SECOND)
)
GROUP BY customer_id, session_start, session_end;

-- =============================================
-- STEP 4: Hopping Window — Trend Detection (5-min hops over 30-min window)
-- =============================================
-- Overlapping windows allow detecting TRENDS: is this customer getting worse?
-- If risk signals increase across consecutive windows → escalate faster.
CREATE VIEW risk_trends AS
SELECT
    customer_id,
    COUNT(*) AS total_events,
    COUNT(CASE WHEN event_type IN ('payment_failed', 'support_ticket') THEN 1 END) AS risk_events,
    window_start,
    window_end
FROM TABLE(
    HOP(TABLE unified_events, DESCRIPTOR(row_time), INTERVAL '5' MINUTE, INTERVAL '30' MINUTE)
)
GROUP BY customer_id, window_start, window_end;

-- =============================================
-- STEP 5: Customer Profile Materialized (Compacted Topic)
-- =============================================
-- Maintains latest customer state in a compacted topic.
-- Acts as a "streaming table" — always has current state per customer.
INSERT INTO `customer.profiles`
SELECT
    CAST(customer_id AS BYTES) AS key,
    customer_id,
    LAST_VALUE(name) AS name,
    COUNT(*) AS total_events,
    COUNT(CASE WHEN event_type = 'payment_failed' THEN 1 END) AS lifetime_failures,
    COUNT(CASE WHEN event_type = 'support_ticket' THEN 1 END) AS lifetime_tickets,
    MAX(row_time) AS last_activity
FROM unified_events
GROUP BY customer_id;

-- =============================================
-- STEP 6: Ticket Summary (5-minute Tumbling Window)
-- =============================================
-- Aggregates support tickets every 5 minutes for AI summarization.
-- Produces to support.tickets.summary topic consumed by employee dashboard.
INSERT INTO `support.tickets.summary`
SELECT
    CAST('ticket-summary' AS BYTES) AS key,
    COUNT(*) AS ticket_count,
    LISTAGG(CONCAT(name, ': ', subject), ' | ') AS subjects,
    CAST(window_start AS STRING) AS window_start,
    CAST(window_end AS STRING) AS window_end,
    ARRAY_AGG(DISTINCT severity) AS severities
FROM TABLE(TUMBLE(TABLE `support.tickets.v3`, DESCRIPTOR(`$rowtime`), INTERVAL '5' MINUTE))
WHERE subject IS NOT NULL
GROUP BY window_start, window_end
HAVING COUNT(*) > 0;

-- =============================================
-- STEP 7: Churn Velocity (Time Between Escalating Events)
-- =============================================
-- Measures how fast a customer is escalating: time between first ticket and payment failure.
-- Faster escalation = higher urgency for AI agents.
CREATE VIEW churn_velocity AS
SELECT
    customer_id,
    MIN(CASE WHEN event_type = 'support_ticket' THEN row_time END) AS first_ticket_time,
    MIN(CASE WHEN event_type = 'payment_failed' THEN row_time END) AS first_failure_time,
    TIMESTAMPDIFF(MINUTE,
        MIN(CASE WHEN event_type = 'support_ticket' THEN row_time END),
        MIN(CASE WHEN event_type = 'payment_failed' THEN row_time END)
    ) AS minutes_to_escalation
FROM TABLE(TUMBLE(TABLE unified_events, DESCRIPTOR(row_time), INTERVAL '30' MINUTE))
GROUP BY customer_id, window_start, window_end
HAVING MIN(CASE WHEN event_type = 'support_ticket' THEN row_time END) IS NOT NULL
   AND MIN(CASE WHEN event_type = 'payment_failed' THEN row_time END) IS NOT NULL;
