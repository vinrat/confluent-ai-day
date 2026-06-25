-- =============================================
-- FLINK SQL QUERIES MATCHING YOUR EXACT SCHEMA
-- =============================================
-- Schema: customer_id, event_type, name, severity, subject, ticket_id, timestamp

-- =============================================
-- QUERY 1: TICKET SUMMARY (Matches your working query)
-- =============================================
INSERT INTO `support.tickets.summary`
SELECT
    CAST('all' AS BYTES) AS key,
    COUNT(*) AS ticket_count,
    LISTAGG(subject, ' | ') AS subjects,
    CAST(window_end AS STRING) AS window_end
FROM TABLE(TUMBLE(TABLE `support.tickets`, DESCRIPTOR(`$rowtime`), INTERVAL '5' MINUTE))
GROUP BY window_start, window_end;

-- =============================================
-- QUERY 2: RISK SCORING (MEDIUM/HIGH/CRITICAL)
-- =============================================
-- Using your exact schema fields
INSERT INTO `customer.risk.scores`
SELECT
    CAST(customer_id AS BYTES) AS key,
    customer_id,
    COALESCE(name, 'Unknown') AS customer_name,
    event_type,
    COUNT(*) AS ticket_count,
    0 AS payment_failures,
    0 AS cart_abandoned,
    CASE
        -- CRITICAL: 3+ tickets in 1 minute OR critical severity
        WHEN COUNT(*) >= 3 THEN 'CRITICAL'
        WHEN COUNT(CASE WHEN severity = 'critical' THEN 1 END) >= 1 THEN 'CRITICAL'
        
        -- HIGH: 2+ tickets OR high severity
        WHEN COUNT(*) >= 2 THEN 'HIGH'
        WHEN COUNT(CASE WHEN severity = 'high' THEN 1 END) >= 1 THEN 'HIGH'
        
        -- MEDIUM: 1 ticket with medium severity OR any single ticket
        WHEN COUNT(CASE WHEN severity = 'medium' THEN 1 END) >= 1 THEN 'MEDIUM'
        WHEN COUNT(*) >= 1 THEN 'MEDIUM'
        
        -- LOW: no significant activity
        ELSE 'LOW'
    END AS risk_level,
    CAST(window_end AS STRING) AS window_end
FROM TABLE(TUMBLE(TABLE `support.tickets`, DESCRIPTOR(`$rowtime`), INTERVAL '1' MINUTE))
WHERE event_type = 'support_ticket'
GROUP BY customer_id, name, event_type, window_start, window_end
HAVING COUNT(*) > 0;

-- =============================================
-- QUERY 3: CUSTOMER ACTIVITY SUMMARY (Optional)
-- =============================================
-- Track customer activity patterns
INSERT INTO `customer.profiles`
SELECT
    CAST(customer_id AS BYTES) AS key,
    customer_id,
    COALESCE(name, 'Unknown') AS name,
    COUNT(*) AS total_tickets,
    COUNT(CASE WHEN severity = 'high' THEN 1 END) AS high_severity_tickets,
    COUNT(CASE WHEN severity = 'critical' THEN 1 END) AS critical_tickets,
    MAX(`$rowtime`) AS last_activity,
    CAST(window_end AS STRING) AS window_end
FROM TABLE(TUMBLE(TABLE `support.tickets`, DESCRIPTOR(`$rowtime`), INTERVAL '5' MINUTE))
WHERE event_type = 'support_ticket'
GROUP BY customer_id, name, window_start, window_end;