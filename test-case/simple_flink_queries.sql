-- =============================================
-- SIMPLE WORKING FLINK SQL QUERIES
-- =============================================
-- Start with these basic queries first

-- =============================================
-- 1. TICKET SUMMARY ONLY (Your working query)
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
-- 2. SIMPLE RISK SCORING (MEDIUM/HIGH/CRITICAL)
-- =============================================
-- Basic risk scoring from support tickets only
INSERT INTO `customer.risk.scores`
SELECT
    CAST(customer_id AS BYTES) AS key,
    customer_id,
    name AS customer_name,
    'support_ticket' AS event_type,
    COUNT(*) AS ticket_count,
    0 AS payment_failures,
    0 AS cart_abandoned,
    CASE
        -- CRITICAL: 3+ tickets in 1 minute (escalation)
        WHEN COUNT(*) >= 3 THEN 'CRITICAL'
        
        -- HIGH: 2+ tickets or any high severity ticket
        WHEN COUNT(*) >= 2 THEN 'HIGH'
        WHEN COUNT(CASE WHEN severity = 'high' THEN 1 END) >= 1 THEN 'HIGH'
        WHEN COUNT(CASE WHEN severity = 'critical' THEN 1 END) >= 1 THEN 'CRITICAL'
        
        -- MEDIUM: 1 ticket
        WHEN COUNT(*) >= 1 THEN 'MEDIUM'
        
        -- LOW: no activity
        ELSE 'LOW'
    END AS risk_level,
    CAST(window_end AS STRING) AS window_end
FROM TABLE(TUMBLE(TABLE `support.tickets`, DESCRIPTOR(`$rowtime`), INTERVAL '1' MINUTE))
GROUP BY customer_id, name, window_start, window_end
HAVING COUNT(*) > 0;