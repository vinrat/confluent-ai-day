-- ============================================
-- CONFLUENT CLOUD RECOMMENDED SYNTAX
-- Adapted for RevenueOS Streaming Agent
-- ============================================

-- STEP 1: Create input table (stream of customer churn prompts)
CREATE TABLE customer_churn_prompts (
  id STRING,
  customer_id STRING,
  prompt STRING
);

-- STEP 2: Create Agent system table to capture log events (EXACT syntax from console)
CREATE TABLE `agent_system_table` (
  `agent_name` STRING NOT NULL,
  `job_id` STRING NOT NULL,
  `request_id` STRING NOT NULL,
  `statement_name` STRING NOT NULL,
  `iteration` INT NOT NULL,
  `type` STRING NOT NULL,
  `data` STRING NOT NULL,
  `metrics` STRING
) WITH (
  'value.format' = 'avro-registry'
);

-- STEP 3: Create output table for agent results
CREATE TABLE agent_results (
  customer_id STRING,
  agent_status STRING,
  agent_response STRING,
  processed_at TIMESTAMP(3)
);

-- STEP 4: Populate input table with RevenueOS customer data
INSERT INTO customer_churn_prompts
VALUES
  ('test-001', 'cust_042', 'Analyze customer cust_042 for churn risk: Payment failed 3 times, Enterprise customer with $1200 MRR, filed critical support ticket. Provide JSON response with churn_probability, confidence_score, risk_level, recommended_action, revenue_at_risk fields.'),
  ('test-002', 'cust_043', 'Analyze customer cust_043 for churn risk: Cart abandoned twice, Business customer with $800 MRR, email unsubscribed. Provide JSON response with churn_probability, confidence_score, risk_level, recommended_action, revenue_at_risk fields.'),
  ('test-003', 'cust_044', 'Analyze customer cust_044 for churn risk: Support ticket escalation, Enterprise customer with $2400 MRR, complained about service quality. Provide JSON response with churn_probability, confidence_score, risk_level, recommended_action, revenue_at_risk fields.');

-- STEP 5: Run agent and store results (INSERT INTO for persistence)
INSERT INTO agent_results
SELECT 
  customer_id,
  status as agent_status,
  response as agent_response,
  CURRENT_TIMESTAMP as processed_at
FROM customer_churn_prompts, 
LATERAL TABLE(AI_RUN_AGENT('MultiAgent', prompt, id, agent_system_table, MAP['debug', true]));

-- STEP 6: Query results to see agent predictions
SELECT 
  customer_id,
  agent_status,
  agent_response,
  processed_at
FROM agent_results 
ORDER BY processed_at DESC;

-- STEP 7: Advanced - Connect to your existing Flink data (OPTIONAL)
-- This connects your existing customer_rag_context to the agent
INSERT INTO customer_churn_prompts
SELECT 
  UUID() as id,
  customer_id,
  CONCAT(
    'Analyze customer ', customer_id, ' for churn risk: ',
    'Recent activity: ', recent_events_summary, '. ',
    'Risk indicators: ', ARRAY_JOIN(churn_risk_indicators, ', '), '. ',
    'MRR: $', CAST(total_mrr AS STRING), ', Tier: ', customer_tier, '. ',
    'Urgency score: ', CAST(avg_urgency_score AS STRING), '. ',
    'Provide JSON response with churn_probability, confidence_score, risk_level, recommended_action, revenue_at_risk fields.'
  ) as prompt
FROM customer_rag_context
WHERE avg_urgency_score > 0.6 
   OR payment_failure_count > 0
   OR support_ticket_count > 1
LIMIT 10;  -- Start with 10 customers for testing

-- STEP 8: Continuous processing (creates a running job)
-- This will process new data automatically as it arrives
INSERT INTO agent_results
SELECT 
  customer_id,
  status,
  response,
  CURRENT_TIMESTAMP
FROM customer_churn_prompts, 
LATERAL TABLE(AI_RUN_AGENT('MultiAgent', prompt, id, agent_system_table, MAP['debug', true]))
WHERE processed_at IS NULL OR processed_at > NOW() - INTERVAL '1' HOUR;