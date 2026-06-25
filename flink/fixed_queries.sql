-- ============================================
-- CORRECTED Flink SQL - No ORDER BY Issues
-- Confluent Cloud Flink Streaming Queries
-- ============================================

-- STEP 1: Create results table with proper time attribute
CREATE TABLE agent_results (
  customer_id STRING,
  agent_status STRING,
  agent_response STRING,
  processed_at TIMESTAMP(3),
  WATERMARK FOR processed_at AS processed_at - INTERVAL '30' SECOND
);

-- STEP 2: View results (NO ORDER BY - use LIMIT instead)
SELECT 
  customer_id,
  agent_status,
  agent_response,
  processed_at
FROM agent_results 
LIMIT 10;

-- STEP 3: Alternative - Use window functions for ordering
SELECT 
  customer_id,
  agent_status,
  agent_response,
  processed_at
FROM (
  SELECT *,
    ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY processed_at DESC) as rn
  FROM agent_results
) WHERE rn = 1;

-- STEP 4: Simple query to check latest results (RECOMMENDED)
SELECT * FROM agent_results LIMIT 5;

-- STEP 5: Count results instead of ordering
SELECT 
  COUNT(*) as total_predictions,
  COUNT(CASE WHEN agent_status = 'SUCCESS' THEN 1 END) as successful,
  MAX(processed_at) as latest_prediction
FROM agent_results;

-- STEP 6: Filter by time range instead of ordering
SELECT 
  customer_id,
  agent_status,
  agent_response,
  processed_at
FROM agent_results 
WHERE processed_at >= NOW() - INTERVAL '1' HOUR;

-- STEP 7: Group by status (works better than ordering)
SELECT 
  agent_status,
  COUNT(*) as count,
  MAX(processed_at) as latest_time
FROM agent_results 
GROUP BY agent_status;