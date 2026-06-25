-- ============================================
-- CORRECT Confluent Cloud Flink SQL Syntax
-- Based on supported options in your error message
-- ============================================

-- STEP 1: Create Agent Input Table (CORRECT SYNTAX)
CREATE TABLE customer_churn_input (
    id STRING,
    customer_id STRING,
    prompt STRING,
    request_id STRING,
    created_at TIMESTAMP(3)
) WITH (
    'connector' = 'confluent',
    'value.format' = 'json',
    'kafka.cleanup-policy' = 'delete',
    'kafka.retention.time' = '7d'
);

-- STEP 2: Create Agent System Table (CORRECT SYNTAX)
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
    'connector' = 'confluent',
    'value.format' = 'avro-registry',
    'kafka.cleanup-policy' = 'delete',
    'kafka.retention.time' = '7d'
);

-- STEP 3: Create Agent Output Table (CORRECT SYNTAX)
CREATE TABLE agent_churn_predictions (
    customer_id STRING,
    agent_response STRING,
    processing_status STRING,
    prediction_timestamp TIMESTAMP(3),
    confidence_score DOUBLE,
    risk_level STRING
) WITH (
    'connector' = 'confluent',
    'value.format' = 'json',
    'kafka.cleanup-policy' = 'delete',
    'kafka.retention.time' = '7d'
);

-- STEP 4: Create Enhanced Predictions Table (CORRECT SYNTAX)
CREATE TABLE parsed_agent_predictions (
    customer_id STRING,
    churn_probability DOUBLE,
    confidence_score DOUBLE,
    risk_level STRING,
    recommended_action STRING,
    revenue_at_risk DOUBLE,
    prediction_timestamp TIMESTAMP(3)
) WITH (
    'connector' = 'confluent',
    'value.format' = 'json',
    'kafka.cleanup-policy' = 'delete',
    'kafka.retention.time' = '7d'
);

-- STEP 5: Test Data Insert (Optional - for testing)
INSERT INTO customer_churn_input VALUES (
    'test-001',
    'cust_042', 
    'Analyze customer cust_042 with high churn risk: Payment failed 3 times, Enterprise customer $1200 MRR, filed critical support ticket. Provide JSON response with churn_probability, confidence_score, risk_level, recommended_action, revenue_at_risk fields.',
    'cust_042',
    CURRENT_TIMESTAMP
);