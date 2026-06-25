-- ============================================
-- Confluent Flink SQL - RAG-Driven AI Pipeline
-- Real-time Customer Intelligence with AI Model Inference
-- ============================================

-- STEP 1: Create enriched customer events stream with embeddings preparation
-- This transforms raw events into ML-ready format for RAG
CREATE TABLE customer_events_enriched (
    customer_id STRING,
    event_type STRING,
    event_content STRING,  -- Concatenated searchable content
    event_metadata MAP<STRING, STRING>,
    event_timestamp TIMESTAMP(3),
    mrr DOUBLE,
    plan STRING,
    severity STRING,
    -- Derived fields for AI inference
    content_tokens ARRAY<STRING>,  -- Tokenized for embedding
    content_length INT,
    event_category STRING,  -- Categorized for better RAG
    urgency_score DOUBLE,   -- Computed urgency for AI routing
    WATERMARK FOR event_timestamp AS event_timestamp - INTERVAL '30' SECOND
) WITH (
    'connector' = 'confluent-cloud-kafka',
    'topic' = 'customer.events.enriched',
    'key.format' = 'raw',
    'value.format' = 'json'
);

-- STEP 2: Real-time event enrichment with AI-ready transformations
-- Transforms raw support tickets into RAG-optimized format
INSERT INTO customer_events_enriched
SELECT 
    customer_id,
    event_type,
    -- Create searchable content for RAG
    CASE 
        WHEN event_type = 'support_ticket' THEN 
            CONCAT('SUPPORT: ', COALESCE(subject, ''), ' - ', COALESCE(message, ''), ' [', COALESCE(severity, 'medium'), ']')
        WHEN event_type = 'payment_failed' THEN 
            CONCAT('PAYMENT FAILED: $', CAST(amount AS STRING), ' - Reason: ', COALESCE(reason, 'unknown'), ' (Attempt #', CAST(retry_count AS STRING), ')')
        WHEN event_type = 'cart_abandoned' THEN 
            CONCAT('CART ABANDONED: Value $', CAST(cart_value AS STRING), ' - Items: ', ARRAY_JOIN(items, ', '), ' - Reason: ', COALESCE(reason, 'unknown'))
        ELSE CONCAT(UPPER(event_type), ': ', COALESCE(subject, COALESCE(product, 'General event')))
    END as event_content,
    -- Metadata for RAG context
    MAP[
        'original_event_type', event_type,
        'timestamp_hour', CAST(EXTRACT(HOUR FROM PROCTIME()) AS STRING),
        'business_impact', CASE WHEN mrr > 1000 THEN 'high' WHEN mrr > 500 THEN 'medium' ELSE 'low' END,
        'customer_tier', CASE WHEN plan IN ('Enterprise', 'Premium') THEN 'enterprise' ELSE 'standard' END
    ] as event_metadata,
    CAST(timestamp AS TIMESTAMP(3)) as event_timestamp,
    COALESCE(mrr, 0.0) as mrr,
    COALESCE(plan, 'Standard') as plan,
    COALESCE(severity, 'medium') as severity,
    -- AI-ready transformations
    SPLIT(REGEXP_REPLACE(LOWER(
        CASE 
            WHEN event_type = 'support_ticket' THEN CONCAT(COALESCE(subject, ''), ' ', COALESCE(message, ''))
            ELSE COALESCE(subject, COALESCE(product, event_type))
        END
    ), '[^a-z0-9\s]', ''), ' ') as content_tokens,
    LENGTH(COALESCE(subject, '') + ' ' + COALESCE(message, '')) as content_length,
    -- Smart categorization for RAG routing
    CASE 
        WHEN event_type = 'support_ticket' AND severity IN ('critical', 'high') THEN 'urgent_support'
        WHEN event_type = 'payment_failed' AND retry_count > 1 THEN 'payment_crisis'
        WHEN event_type = 'cart_abandoned' AND cart_value > 500 THEN 'high_value_loss'
        WHEN event_type IN ('email_unsubscribe', 'subscription_cancel') THEN 'churn_signal'
        ELSE 'standard_engagement'
    END as event_category,
    -- Urgency scoring for AI prioritization
    CASE 
        WHEN event_type = 'payment_failed' AND retry_count > 2 THEN 0.95
        WHEN event_type = 'support_ticket' AND severity = 'critical' THEN 0.90
        WHEN event_type = 'cart_abandoned' AND cart_value > 1000 THEN 0.80
        WHEN mrr > 1000 AND event_type IN ('support_ticket', 'payment_failed') THEN 0.75
        WHEN event_type = 'email_unsubscribe' THEN 0.60
        ELSE 0.30
    END as urgency_score
FROM support_tickets_v1
UNION ALL
SELECT 
    customer_id,
    event_type,
    CONCAT('PAYMENT: ', COALESCE(reason, 'failed'), ' - Amount: $', CAST(amount AS STRING)),
    MAP['payment_method', COALESCE(payment_method, 'unknown'), 'failure_code', COALESCE(failure_code, '')],
    CAST(timestamp AS TIMESTAMP(3)),
    0.0, 'Unknown', 'high',
    SPLIT(LOWER(COALESCE(reason, 'payment failed')), ' '),
    LENGTH(COALESCE(reason, '')),
    'payment_crisis',
    0.85
FROM payments_events
WHERE status = 'failed'
UNION ALL
SELECT 
    customer_id,
    event_type,
    CONCAT('ORDER: ', COALESCE(product, 'unknown'), ' - $', CAST(amount AS STRING)),
    MAP['product_category', COALESCE(category, 'general'), 'order_status', 'completed'],
    CAST(timestamp AS TIMESTAMP(3)),
    0.0, 'Unknown', 'low',
    SPLIT(LOWER(COALESCE(product, 'order')), ' '),
    LENGTH(COALESCE(product, '')),
    'positive_engagement',
    0.20
FROM orders_events
WHERE status = 'completed';

-- STEP 3: Real-time RAG context aggregation using Flink windowing
-- Creates customer context summaries for AI model inference
CREATE TABLE customer_rag_context (
    customer_id STRING,
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    -- RAG context fields
    recent_events_summary STRING,
    event_types_array ARRAY<STRING>,
    avg_urgency_score DOUBLE,
    total_interactions INT,
    support_ticket_count INT,
    payment_failure_count INT,
    high_value_events INT,
    -- AI inference inputs
    context_embedding_input STRING,  -- Prepared for embedding model
    churn_risk_indicators ARRAY<STRING>,
    business_impact_score DOUBLE,
    engagement_trend STRING,
    -- Customer profile enrichment
    customer_tier STRING,
    total_mrr DOUBLE,
    PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
    'connector' = 'confluent-cloud-kafka',
    'topic' = 'customer.rag.context',
    'key.format' = 'raw',
    'value.format' = 'json'
);

-- STEP 4: Windowed RAG context aggregation (5-minute tumbling windows)
-- Real-time customer intelligence aggregation for AI models
INSERT INTO customer_rag_context
SELECT 
    customer_id,
    TUMBLE_START(event_timestamp, INTERVAL '5' MINUTE) as window_start,
    TUMBLE_END(event_timestamp, INTERVAL '5' MINUTE) as window_end,
    
    -- Create RAG-optimized context summary
    CONCAT(
        'Customer ', customer_id, ' recent activity: ',
        STRING_AGG(
            CONCAT('[', event_category, '] ', LEFT(event_content, 100)), 
            ' | '
        ),
        ' Total interactions: ', CAST(COUNT(*) AS STRING),
        ' Avg urgency: ', CAST(ROUND(AVG(urgency_score), 2) AS STRING)
    ) as recent_events_summary,
    
    COLLECT(DISTINCT event_type) as event_types_array,
    AVG(urgency_score) as avg_urgency_score,
    COUNT(*) as total_interactions,
    COUNT(CASE WHEN event_type = 'support_ticket' THEN 1 END) as support_ticket_count,
    COUNT(CASE WHEN event_type = 'payment_failed' THEN 1 END) as payment_failure_count,
    COUNT(CASE WHEN urgency_score > 0.7 THEN 1 END) as high_value_events,
    
    -- Prepare embedding input for AI model
    STRING_AGG(event_content, ' ') as context_embedding_input,
    
    -- Churn risk indicators for AI inference
    COLLECT(
        CASE 
            WHEN event_category IN ('payment_crisis', 'urgent_support', 'churn_signal') 
            THEN event_category 
        END
    ) as churn_risk_indicators,
    
    -- Business impact scoring
    CASE 
        WHEN MAX(mrr) > 1000 AND AVG(urgency_score) > 0.6 THEN 0.9
        WHEN MAX(mrr) > 500 AND COUNT(*) > 3 THEN 0.7
        WHEN AVG(urgency_score) > 0.8 THEN 0.8
        ELSE AVG(urgency_score)
    END as business_impact_score,
    
    -- Engagement trend analysis
    CASE 
        WHEN COUNT(*) > 5 AND AVG(urgency_score) > 0.7 THEN 'deteriorating'
        WHEN COUNT(*) > 3 AND AVG(urgency_score) > 0.5 THEN 'at_risk'
        WHEN COUNT(*) <= 2 AND AVG(urgency_score) < 0.4 THEN 'stable'
        ELSE 'monitoring_needed'
    END as engagement_trend,
    
    -- Customer segmentation
    CASE 
        WHEN MAX(mrr) > 1000 OR MAX(plan) IN ('Enterprise', 'Premium') THEN 'enterprise'
        WHEN MAX(mrr) > 500 THEN 'business' 
        ELSE 'standard'
    END as customer_tier,
    
    MAX(mrr) as total_mrr
    
FROM customer_events_enriched
WHERE event_timestamp >= NOW() - INTERVAL '1' HOUR  -- Recent events only
GROUP BY 
    customer_id,
    TUMBLE(event_timestamp, INTERVAL '5' MINUTE);

-- STEP 5: AI Model Inference Trigger Stream
-- Triggers AI model inference when high-risk patterns detected
CREATE TABLE ai_inference_triggers (
    customer_id STRING,
    trigger_timestamp TIMESTAMP(3),
    trigger_reason STRING,
    inference_type STRING,  -- 'churn_prediction', 'support_routing', 'retention_action'
    context_data STRING,   -- RAG context for AI model
    urgency_priority INT,  -- 1=critical, 2=high, 3=medium
    business_impact DOUBLE,
    model_inputs MAP<STRING, STRING>,
    PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
    'connector' = 'confluent-cloud-kafka',
    'topic' = 'ai.inference.triggers',
    'key.format' = 'raw',
    'value.format' = 'json'
);

-- STEP 6: Real-time AI inference triggering based on RAG context
-- Smart routing to different AI models based on customer patterns
INSERT INTO ai_inference_triggers
SELECT 
    customer_id,
    window_end as trigger_timestamp,
    
    -- Smart trigger reasoning
    CASE 
        WHEN payment_failure_count >= 2 AND support_ticket_count >= 1 THEN 'Critical: Payment + Support Issues'
        WHEN avg_urgency_score > 0.8 AND total_interactions > 3 THEN 'High Risk: Multiple Escalations'
        WHEN business_impact_score > 0.7 AND engagement_trend = 'deteriorating' THEN 'Churn Risk: Pattern Detection'
        WHEN CARDINALITY(churn_risk_indicators) > 0 THEN 'Churn Signals Detected'
        ELSE 'Proactive Monitoring Needed'
    END as trigger_reason,
    
    -- Route to appropriate AI model
    CASE 
        WHEN payment_failure_count >= 2 THEN 'payment_recovery'
        WHEN support_ticket_count >= 2 OR avg_urgency_score > 0.8 THEN 'churn_prediction'
        WHEN business_impact_score > 0.6 THEN 'retention_action'
        ELSE 'customer_health_check'
    END as inference_type,
    
    -- RAG context for AI model
    CONCAT(
        'CUSTOMER_PROFILE: Tier=', customer_tier, ' MRR=$', CAST(total_mrr AS STRING),
        ' RECENT_ACTIVITY: ', recent_events_summary,
        ' RISK_FACTORS: ', ARRAY_JOIN(churn_risk_indicators, ','),
        ' ENGAGEMENT: ', engagement_trend,
        ' BUSINESS_IMPACT: ', CAST(business_impact_score AS STRING)
    ) as context_data,
    
    -- Priority routing
    CASE 
        WHEN avg_urgency_score > 0.8 OR payment_failure_count >= 2 THEN 1  -- Critical
        WHEN business_impact_score > 0.7 OR support_ticket_count >= 2 THEN 2  -- High  
        ELSE 3  -- Medium
    END as urgency_priority,
    
    business_impact_score,
    
    -- Structured inputs for AI model
    MAP[
        'customer_tier', customer_tier,
        'mrr', CAST(total_mrr AS STRING),
        'urgency_score', CAST(avg_urgency_score AS STRING),
        'interaction_count', CAST(total_interactions AS STRING),
        'payment_failures', CAST(payment_failure_count AS STRING),
        'support_tickets', CAST(support_ticket_count AS STRING),
        'engagement_trend', engagement_trend,
        'risk_indicators', ARRAY_JOIN(churn_risk_indicators, '|')
    ] as model_inputs

FROM customer_rag_context
WHERE 
    -- Only trigger AI inference for significant events
    (avg_urgency_score > 0.6 
     OR payment_failure_count > 0 
     OR support_ticket_count > 0
     OR business_impact_score > 0.5)
    AND window_end >= NOW() - INTERVAL '10' MINUTE;  -- Recent windows only

-- STEP 7: AI Model Results Stream
-- Stores AI model inference results for downstream consumption
CREATE TABLE ai_model_results (
    customer_id STRING,
    inference_id STRING,
    model_type STRING,
    inference_timestamp TIMESTAMP(3),
    -- AI Model Outputs
    churn_probability DOUBLE,
    recommended_action STRING,
    action_priority INT,
    confidence_score DOUBLE,
    -- RAG-Enhanced Outputs  
    personalized_message STRING,
    context_relevance_score DOUBLE,
    similar_customer_patterns ARRAY<STRING>,
    -- Business Metrics
    revenue_at_risk DOUBLE,
    expected_ltv_impact DOUBLE,
    intervention_urgency STRING
) WITH (
    'connector' = 'confluent-cloud-kafka',
    'topic' = 'ai.model.results',
    'key.format' = 'raw', 
    'value.format' = 'json'
);

-- STEP 8: Real-time Model Performance Analytics
-- Track AI model effectiveness using Flink windowing
CREATE TABLE model_performance_metrics (
    model_type STRING,
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3), 
    total_inferences INT,
    avg_confidence DOUBLE,
    high_risk_predictions INT,
    critical_alerts_triggered INT,
    avg_revenue_at_risk DOUBLE,
    PRIMARY KEY (model_type) NOT ENFORCED
) WITH (
    'connector' = 'confluent-cloud-kafka',
    'topic' = 'ai.model.performance',
    'key.format' = 'raw',
    'value.format' = 'json'
);

-- STEP 9: Model performance aggregation (15-minute windows)
INSERT INTO model_performance_metrics
SELECT 
    model_type,
    TUMBLE_START(inference_timestamp, INTERVAL '15' MINUTE) as window_start,
    TUMBLE_END(inference_timestamp, INTERVAL '15' MINUTE) as window_end,
    COUNT(*) as total_inferences,
    AVG(confidence_score) as avg_confidence,
    COUNT(CASE WHEN churn_probability > 0.7 THEN 1 END) as high_risk_predictions,
    COUNT(CASE WHEN action_priority = 1 THEN 1 END) as critical_alerts_triggered,
    AVG(revenue_at_risk) as avg_revenue_at_risk
FROM ai_model_results
GROUP BY 
    model_type,
    TUMBLE(inference_timestamp, INTERVAL '15' MINUTE);

-- STEP 10: Customer Journey Analytics with RAG Context
-- Advanced customer journey analysis using session windows
CREATE TABLE customer_journey_analysis (
    customer_id STRING,
    journey_start TIMESTAMP(3),
    journey_end TIMESTAMP(3),
    journey_duration_minutes BIGINT,
    -- Journey Metrics
    total_touchpoints INT,
    escalation_path ARRAY<STRING>,
    resolution_status STRING,
    journey_sentiment STRING,  -- derived from RAG context
    -- AI Insights
    intervention_effectiveness DOUBLE,
    predicted_outcome STRING,
    actual_outcome STRING
) WITH (
    'connector' = 'confluent-cloud-kafka',
    'topic' = 'customer.journey.analysis',
    'key.format' = 'raw',
    'value.format' = 'json'
);

-- Session-based customer journey tracking (30-minute session gaps)
INSERT INTO customer_journey_analysis  
SELECT 
    customer_id,
    SESSION_START(event_timestamp, INTERVAL '30' MINUTE) as journey_start,
    SESSION_END(event_timestamp, INTERVAL '30' MINUTE) as journey_end,
    TIMESTAMPDIFF(MINUTE, 
        SESSION_START(event_timestamp, INTERVAL '30' MINUTE),
        SESSION_END(event_timestamp, INTERVAL '30' MINUTE)
    ) as journey_duration_minutes,
    
    COUNT(*) as total_touchpoints,
    COLLECT(event_category ORDER BY event_timestamp) as escalation_path,
    
    -- Journey resolution analysis
    CASE 
        WHEN MAX(urgency_score) > 0.8 AND COUNT(*) > 3 THEN 'escalated'
        WHEN AVG(urgency_score) < 0.4 THEN 'resolved'
        ELSE 'in_progress'
    END as resolution_status,
    
    -- Sentiment derived from event patterns
    CASE 
        WHEN COUNT(CASE WHEN event_category LIKE '%crisis%' THEN 1 END) > 0 THEN 'frustrated'
        WHEN AVG(urgency_score) > 0.6 THEN 'concerned' 
        WHEN COUNT(CASE WHEN event_category = 'positive_engagement' THEN 1 END) > 0 THEN 'satisfied'
        ELSE 'neutral'
    END as journey_sentiment,
    
    -- Effectiveness scoring (placeholder for ML model)
    CASE WHEN COUNT(*) <= 2 THEN 0.8 ELSE 0.4 END as intervention_effectiveness,
    
    -- Predictions vs actual (would be populated by ML pipeline)
    'pending_analysis' as predicted_outcome,
    'monitoring' as actual_outcome
    
FROM customer_events_enriched
GROUP BY 
    customer_id,
    SESSION(event_timestamp, INTERVAL '30' MINUTE);