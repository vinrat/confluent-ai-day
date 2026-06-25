-- ============================================
-- CORRECTED Confluent Streaming Agent Integration SQL
-- Fixed format specifications for Confluent Cloud
-- ============================================

-- STEP 1: Create Agent Input Table (CORRECTED)
CREATE TABLE customer_churn_input (
    id STRING,
    customer_id STRING,
    prompt STRING,
    request_id STRING,
    created_at TIMESTAMP(3)
) WITH (
    'connector' = 'kafka',
    'topic' = 'customer_churn_input',
    'properties.bootstrap.servers' = 'your-bootstrap-servers',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- STEP 2: Create System Logs Table (CORRECTED)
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
    'connector' = 'kafka',
    'topic' = 'agent_system_logs',
    'properties.bootstrap.servers' = 'your-bootstrap-servers',
    'format' = 'avro-confluent',
    'avro-confluent.schema-registry.url' = 'your-schema-registry-url'
);

-- STEP 3: Create Agent Output Table (CORRECTED)  
CREATE TABLE agent_churn_predictions (
    customer_id STRING,
    agent_response STRING,
    processing_status STRING,
    prediction_timestamp TIMESTAMP(3),
    confidence_score DOUBLE,
    risk_level STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'agent.churn.predictions',
    'properties.bootstrap.servers' = 'your-bootstrap-servers',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- ALTERNATIVE: Simplified Version for Confluent Cloud UI
-- Use this if above doesn't work:

-- SIMPLE VERSION 1: Agent Input
CREATE TABLE customer_churn_input (
    customer_id STRING,
    prompt STRING,
    request_id STRING
);

-- SIMPLE VERSION 2: Agent Output  
CREATE TABLE agent_churn_predictions (
    customer_id STRING,
    agent_response STRING,
    processing_status STRING
);

-- SIMPLE VERSION 3: System Table
CREATE TABLE agent_system_table (
    agent_name STRING,
    job_id STRING,
    request_id STRING,
    statement_name STRING,
    iteration INT,
    type STRING,
    data STRING,
    metrics STRING
);