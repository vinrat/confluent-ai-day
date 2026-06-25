-- =============================================
-- TEST QUERIES TO VERIFY DATA FLOW
-- =============================================
-- Run these first to verify your schema and data

-- TEST 1: Check if data is flowing
SELECT 
    customer_id,
    name,
    event_type,
    severity,
    subject,
    ticket_id,
    `$rowtime`
FROM `support.tickets`
LIMIT 5;

-- TEST 2: Count events by severity
SELECT 
    severity,
    COUNT(*) as count,
    MAX(`$rowtime`) as latest_event
FROM `support.tickets`
WHERE event_type = 'support_ticket'
GROUP BY severity;

-- TEST 3: Test the window function
SELECT
    COUNT(*) AS ticket_count,
    CAST(window_end AS STRING) AS window_end
FROM TABLE(TUMBLE(TABLE `support.tickets`, DESCRIPTOR(`$rowtime`), INTERVAL '1' MINUTE))
WHERE event_type = 'support_ticket'
GROUP BY window_start, window_end
LIMIT 3;