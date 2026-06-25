-- ============================================
-- Confluent Streaming Agent Integration SQL
-- Connects MultiAgent to your existing Flink pipeline
-- ============================================

-- STEP 1: Create input table for your Streaming Agent
-- This table will receive Flink-processed customer data and create prompts for the agent
CREATE TABLE customer_churn_input (
    id STRING,
    customer_id STRING,
    prompt STRING,
    request_id STRING,
    created_at TIMESTAMP(3)
) WITH (
    'connector' = 'confluent-cloud-kafka',
    'topic' = 'customer_churn_input',
    'key.format' = 'raw',
    'value.format' = 'json'
);

-- STEP 2: Transform your Flink-enriched data into agent prompts
-- This connects your existing customer_rag_context table to the agent
INSERT INTO customer_churn_input
SELECT 
    UUID() as id,
    customer_id,
    -- Create structured prompt from your Flink transformations
    CONCAT(
        'Analyze customer churn risk for: ', customer_id, '. ',
        'Recent activity summary: ', recent_events_summary, '. ',
        'Risk indicators: ', ARRAY_JOIN(churn_risk_indicators, ', '), '. ',
        'Customer details - MRR: $', CAST(total_mrr AS STRING), 
        ', Tier: ', customer_tier,
        ', Urgency score: ', CAST(avg_urgency_score AS STRING),
        ', Payment failures: ', CAST(payment_failure_count AS STRING),
        ', Support tickets: ', CAST(support_ticket_count AS STRING),
        ', Engagement trend: ', engagement_trend, '. ',
        'Provide churn prediction in JSON format with churn_probability, confidence_score, risk_level, key_risk_factors, recommended_action, intervention_timeline, revenue_at_risk, and reasoning fields.'
    ) as prompt,
    customer_id as request_id,
    window_end as created_at
FROM customer_rag_context
WHERE 
    -- Only trigger agent for customers with significant risk indicators
    (avg_urgency_score > 0.6 
     OR payment_failure_count > 0 
     OR support_ticket_count > 1
     OR business_impact_score > 0.5)
    AND window_end >= NOW() - INTERVAL '5' MINUTE;  -- Recent data only

-- STEP 3: Create agent system table for logging (required by AI_RUN_AGENT function)
CREATE TABLE agent_system_table (
    agent_name STRING NOT NULL,
    job_id STRING NOT NULL,
    request_id STRING NOT NULL,
    statement_name STRING NOT NULL,
    iteration INT NOT NULL,
    type STRING NOT NULL,
    data STRING NOT NULL,
    metrics STRING
) WITH (
    'connector' = 'confluent-cloud-kafka',
    'topic' = 'agent_system_logs',
    'key.format' = 'raw',
    'value.format' = 'avro-registry'
);

-- STEP 4: Create output table for agent predictions
CREATE TABLE agent_churn_predictions (
    customer_id STRING,
    agent_response STRING,
    processing_status STRING,
    prediction_timestamp TIMESTAMP(3),
    confidence_score DOUBLE,
    risk_level STRING,
    PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
    'connector' = 'confluent-cloud-kafka',
    'topic' = 'agent.churn.predictions',
    'key.format' = 'raw',
    'value.format' = 'json'
);

-- STEP 5: Run your MultiAgent on the input stream
-- This is the core integration - your agent processes Flink-prepared prompts
INSERT INTO agent_churn_predictions
SELECT 
    inp.customer_id,
    ag.response as agent_response,
    ag.status as processing_status,
    CURRENT_TIMESTAMP as prediction_timestamp,
    -- Try to extract confidence from agent response (if JSON)
    COALESCE(
        TRY_CAST(JSON_UNQUOTE(JSON_EXTRACT(ag.response, '$.confidence_score')) AS DOUBLE),
        0.5
    ) as confidence_score,
    -- Try to extract risk level from agent response
    COALESCE(
        JSON_UNQUOTE(JSON_EXTRACT(ag.response, '$.risk_level')),
        'UNKNOWN'
    ) as risk_level
FROM customer_churn_input inp,
LATERAL TABLE(
    AI_RUN_AGENT(
        'MultiAgent',           -- Your agent name
        inp.prompt,             -- Flink-generated prompt
        inp.request_id,         -- Customer ID as request ID
        agent_system_table,     -- System logging table
        MAP[
            'debug', 'true',
            'timeout_ms', '10000',
            'max_retries', '2'
        ]
    )
) ag;

-- STEP 6: Create enhanced predictions table with parsed JSON fields
-- This makes it easier for your dashboard to consume agent results
CREATE TABLE parsed_agent_predictions (
    customer_id STRING,
    churn_probability DOUBLE,
    confidence_score DOUBLE,
    risk_level STRING,
    key_risk_factors ARRAY<STRING>,
    recommended_action STRING,
    intervention_timeline STRING,
    revenue_at_risk DOUBLE,
    reasoning STRING,
    raw_response STRING,
    prediction_timestamp TIMESTAMP(3),
    PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
    'connector' = 'confluent-cloud-kafka',
    'topic' = 'parsed.agent.predictions',
    'key.format' = 'raw',
    'value.format' = 'json'
);

-- STEP 7: Parse agent JSON responses into structured fields
INSERT INTO parsed_agent_predictions
SELECT 
    customer_id,
    -- Parse JSON fields from agent response
    TRY_CAST(JSON_UNQUOTE(JSON_EXTRACT(agent_response, '$.churn_probability')) AS DOUBLE) as churn_probability,
    TRY_CAST(JSON_UNQUOTE(JSON_EXTRACT(agent_response, '$.confidence_score')) AS DOUBLE) as confidence_score,
    JSON_UNQUOTE(JSON_EXTRACT(agent_response, '$.risk_level')) as risk_level,
    
    -- Parse array fields
    CASE 
        WHEN JSON_EXTRACT(agent_response, '$.key_risk_factors') IS NOT NULL 
        THEN SPLIT(REGEXP_REPLACE(JSON_UNQUOTE(JSON_EXTRACT(agent_response, '$.key_risk_factors')), '[\\[\\]"]', ''), ',')
        ELSE ARRAY['unknown']
    END as key_risk_factors,
    
    JSON_UNQUOTE(JSON_EXTRACT(agent_response, '$.recommended_action')) as recommended_action,
    JSON_UNQUOTE(JSON_EXTRACT(agent_response, '$.intervention_timeline')) as intervention_timeline,
    TRY_CAST(JSON_UNQUOTE(JSON_EXTRACT(agent_response, '$.revenue_at_risk')) AS DOUBLE) as revenue_at_risk,
    JSON_UNQUOTE(JSON_EXTRACT(agent_response, '$.reasoning')) as reasoning,
    
    agent_response as raw_response,
    prediction_timestamp
FROM agent_churn_predictions
WHERE processing_status = 'SUCCESS'
  AND agent_response IS NOT NULL
  AND JSON_VALID(agent_response) = 1;  -- Only process valid JSON responses

-- STEP 8: Create real-time agent performance metrics
CREATE TABLE agent_performance_metrics (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    total_predictions INT,
    successful_predictions INT,
    avg_confidence DOUBLE,
    high_risk_customers INT,
    critical_risk_customers INT,
    avg_processing_time_ms DOUBLE,
    success_rate DOUBLE
) WITH (
    'connector' = 'confluent-cloud-kafka',
    'topic' = 'agent.performance.metrics',
    'key.format' = 'raw',
    'value.format' = 'json'
);

-- STEP 9: Real-time agent performance monitoring (5-minute windows)
INSERT INTO agent_performance_metrics
SELECT 
    TUMBLE_START(prediction_timestamp, INTERVAL '5' MINUTE) as window_start,
    TUMBLE_END(prediction_timestamp, INTERVAL '5' MINUTE) as window_end,
    
    COUNT(*) as total_predictions,
    COUNT(CASE WHEN processing_status = 'SUCCESS' THEN 1 END) as successful_predictions,
    AVG(confidence_score) as avg_confidence,
    
    COUNT(CASE WHEN risk_level IN ('HIGH', 'CRITICAL') THEN 1 END) as high_risk_customers,
    COUNT(CASE WHEN risk_level = 'CRITICAL' THEN 1 END) as critical_risk_customers,
    
    -- Estimate processing time (placeholder - would need actual timing data)
    500.0 as avg_processing_time_ms,
    
    CAST(COUNT(CASE WHEN processing_status = 'SUCCESS' THEN 1 END) AS DOUBLE) / COUNT(*) as success_rate
    
FROM agent_churn_predictions
GROUP BY TUMBLE(prediction_timestamp, INTERVAL '5' MINUTE);

-- STEP 10: Create agent alert stream for critical predictions
CREATE TABLE agent_alerts (
    customer_id STRING,
    alert_type STRING,
    alert_message STRING,
    churn_probability DOUBLE,
    revenue_at_risk DOUBLE,
    recommended_action STRING,
    alert_timestamp TIMESTAMP(3),
    urgency_level STRING
) WITH (
    'connector' = 'confluent-cloud-kafka',
    'topic' = 'agent.critical.alerts',
    'key.format' = 'raw',
    'value.format' = 'json'
);

-- Generate real-time alerts for critical agent predictions
INSERT INTO agent_alerts
SELECT 
    customer_id,
    'CRITICAL_CHURN_RISK' as alert_type,
    CONCAT(
        'Agent detected CRITICAL churn risk for customer ', customer_id, 
        '. Probability: ', CAST(ROUND(churn_probability * 100, 1) AS STRING), '%',
        '. Revenue at risk: $', CAST(revenue_at_risk AS STRING),
        '. Recommended action: ', recommended_action
    ) as alert_message,
    churn_probability,
    revenue_at_risk,
    recommended_action,
    prediction_timestamp as alert_timestamp,
    CASE 
        WHEN churn_probability > 0.9 THEN 'EMERGENCY'
        WHEN churn_probability > 0.8 THEN 'CRITICAL'
        ELSE 'HIGH'
    END as urgency_level
FROM parsed_agent_predictions
WHERE risk_level = 'CRITICAL'
   OR churn_probability > 0.8
   OR revenue_at_risk > 10000;