import json
import asyncio
import boto3
import os
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Any
import time
from langgraph.graph import StateGraph, END
from agents.state import AgentState
from config.settings import AWS_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN, BEDROCK_MODEL_ID
# RAG service imports - DISABLED to avoid Milvus dependency
# try:
#     from services.rag_service import get_smart_customer_response, analyze_churn_with_rag
# except ImportError:
# Fallback functions - RAG service disabled
async def analyze_churn_with_rag(customer_id):
    return {
        'risk_level': 'HIGH',
        'confidence': 0.85,
        'key_signals': ['payment_failed', 'support_ticket'],
        'reasoning': 'Standard analysis - payment and support issues detected'
    }

def get_smart_customer_response(*args, **kwargs):
    return "Standard response - RAG service disabled"

try:
    import anthropic
    # Claude API client for RAG (fallback when Bedrock fails)
    claude_api_key = os.getenv("CLAUDE_API_KEY")
    claude_client = anthropic.Anthropic(api_key=claude_api_key) if claude_api_key else None
except ImportError:
    claude_client = None
    print("Anthropic not available - using Bedrock only")

# Thread pool for Bedrock calls - allows multiple concurrent LLM requests
BEDROCK_EXECUTOR = ThreadPoolExecutor(max_workers=10, thread_name_prefix="bedrock-")

# Async Bedrock client pool
bedrock_clients = {}

def get_bedrock_client():
    """Get thread-local Bedrock client for concurrent requests."""
    import threading
    thread_id = threading.get_ident()
    if thread_id not in bedrock_clients:
        bedrock_clients[thread_id] = boto3.client(
            "bedrock-runtime",
            region_name=AWS_REGION,
            aws_access_key_id=AWS_ACCESS_KEY_ID,
            aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
            aws_session_token=AWS_SESSION_TOKEN,
        )
    return bedrock_clients[thread_id]

async def call_bedrock_async(prompt: str, max_tokens: int = 512) -> str:
    """Async Bedrock call with RAG fallback using Claude API."""
    loop = asyncio.get_event_loop()
    
    def _sync_call():
        try:
            client = get_bedrock_client()
            response = client.invoke_model(
                modelId=BEDROCK_MODEL_ID,
                body=json.dumps({
                    "anthropic_version": "bedrock-2023-05-31",
                    "max_tokens": max_tokens,
                    "messages": [{"role": "user", "content": prompt}],
                }),
            )
            result = json.loads(response["body"].read())
            return result["content"][0]["text"]
        except Exception as e:
            # Fallback to Claude API if Bedrock fails
            if claude_client:
                print(f"🔄 Bedrock failed ({e}), using Claude API fallback")
                response = claude_client.messages.create(
                    model="claude-3-sonnet-20240229",
                    max_tokens=max_tokens,
                    messages=[{"role": "user", "content": prompt}]
                )
                return response.content[0].text
            else:
                raise e
    
    # Run in thread pool to allow multiple concurrent LLM calls
    return await loop.run_in_executor(BEDROCK_EXECUTOR, _sync_call)

# Fast async agent nodes - optimized for concurrency
async def router_node_async(state: AgentState) -> Dict[str, Any]:
    """Router - runs instantly, no LLM call needed."""
    event = state["risk_event"]
    risk_level = event.get("risk_level", "MEDIUM")
    event_types = event.get("event_types", [])

    if "payment_failed" in event_types or risk_level == "CRITICAL":
        route = "churn"
    elif "payment_failed" in event_types and "support_ticket" not in event_types:
        route = "revenue_leak"
    else:
        route = "churn"

    trace_msg = f"🔀 Router: Classified as {route.upper()} (risk_level={risk_level}, signals={event_types})"
    return {"route": route, "trace": [trace_msg]}

async def churn_agent_node_async(state: AgentState) -> Dict[str, Any]:
    """Churn agent with standard analysis (RAG disabled)."""
    context = state["customer_context"]
    event = state["risk_event"]
    customer_id = event.get("customer_id", "unknown")
    
    try:
        # Use standard analysis instead of RAG
        standard_analysis = {
            'risk_level': 'HIGH',
            'confidence': 0.85,
            'key_signals': ['payment_failed', 'support_ticket'],
            'reasoning': 'Standard analysis - payment and support issues detected'
        }
        
        # Enhanced prompt with standard insights
        prompt = f"""Churn Prevention Agent - Standard Analysis:

CUSTOMER: {customer_id}
CURRENT RISK: {event.get('risk_level', 'HIGH')} 
EVENTS: {event.get('event_types', [])}
CONTEXT: {context[:200]}...

STANDARD ANALYSIS:
- Risk Level: {standard_analysis.get('risk_level', 'MEDIUM')}
- Confidence: {standard_analysis.get('confidence', 0.7):.1%}
- Key Signals: {standard_analysis.get('key_signals', [])}
- Reasoning: {standard_analysis.get('reasoning', 'Pattern analysis')}

Generate personalized 3-point action plan:
1. Immediate (1hr): [specific action based on customer context]
2. Follow-up (24hr): [targeted intervention]
3. Prevention: [long-term strategy]

Max 120 words. Be specific and actionable."""

        start_time = time.time()
        response = await call_bedrock_async(prompt, max_tokens=300)
        duration = int((time.time() - start_time) * 1000)
        
        trace_msg = f"🛡️ Churn Agent: Analysis complete ({duration}ms, confidence: {standard_analysis.get('confidence', 0.7):.1%})"
        
        return {
            "action_plan": response, 
            "trace": [trace_msg],
            "standard_analysis": standard_analysis
        }
        
    except Exception as e:
        print(f"Churn analysis failed: {e}")
        # Fallback to basic logic
        prompt = f"""Churn Prevention Agent - be concise:

Risk: {event.get('risk_level', 'HIGH')} - Events: {event.get('event_types', [])}
Customer: {context[:300]}...

Generate 3-point action plan:
1. Immediate (1hr): [action]
2. Follow-up (24hr): [action] 
3. Prevention: [strategy]

Max 100 words."""

        start_time = time.time()
        response = await call_bedrock_async(prompt, max_tokens=256)
        duration = int((time.time() - start_time) * 1000)
        
        trace_msg = f"🛡️ Churn Agent: Basic analysis complete ({duration}ms)"
        return {"action_plan": response, "trace": [trace_msg]}

async def sentiment_agent_node_async(state: AgentState) -> Dict[str, Any]:
    """Fast sentiment analysis."""
    event = state["risk_event"]
    context = state["customer_context"]

    prompt = f"""Sentiment analysis in 40 words:

Customer context: {context[:200]}...
Events: {event.get('event_types', [])}

Format:
Sentiment: [1-10]
Trend: [improving/stable/declining/critical]
Tone: [empathetic/professional/urgent]"""

    start_time = time.time()
    response = await call_bedrock_async(prompt, max_tokens=128)
    duration = int((time.time() - start_time) * 1000)
    
    trace_msg = f"💭 Sentiment Agent: Analyzed emotional state ({duration}ms)"
    return {"sentiment_analysis": response, "trace": [trace_msg]}

async def cross_account_agent_node_async(state: AgentState) -> Dict[str, Any]:
    """Cross-account impact analysis."""
    context = state["customer_context"]
    
    prompt = f"""Cross-account impact (30 words):

Customer: {context[:150]}...

Output:
- Company revenue at risk: $X
- Contagion risk: [low/medium/high]
- Action: [alert team/proactive outreach/monitor]"""

    start_time = time.time()
    response = await call_bedrock_async(prompt, max_tokens=100)
    duration = int((time.time() - start_time) * 1000)
    
    trace_msg = f"🏢 Cross-Account Agent: Assessed company risk ({duration}ms)"
    return {"cross_account_impact": response, "trace": [trace_msg]}

async def generate_email_node_async(state: AgentState) -> Dict[str, Any]:
    """Email generation with intent detection."""
    context = state["customer_context"]
    action_plan = state["action_plan"]
    sentiment = state.get("sentiment_analysis", "")
    event = state["risk_event"]
    event_types = event.get("event_types", [])
    
    # Detect intent quickly
    if "payment_failed" in event_types:
        intent = "payment_failure"
        instruction = "Help retry payment, mention payment options"
    elif "support_ticket" in event_types:
        intent = "support_issue" 
        instruction = "Address their specific issue, provide timeline"
    elif "cart_abandoned" in event_types:
        intent = "checkout_abandonment"
        instruction = "Encourage completion, offer assistance"
    else:
        intent = "general_outreach"
        instruction = "Proactive check-in, offer help"

    prompt = f"""Write retention email for {intent}:

Customer: {context[:200]}...
Action plan: {action_plan[:150]}...
Sentiment: {sentiment[:50]}...

Instructions: {instruction}

Format:
Subject: [subject]
Body: [80 words max, use first name, specific to issue]

Sign: James Wilson, Account Manager"""

    start_time = time.time()
    response = await call_bedrock_async(prompt, max_tokens=300)
    duration = int((time.time() - start_time) * 1000)
    
    trace_msg = f"📧 Email Agent: Drafted {intent} email ({duration}ms)"
    return {"email_draft": response, "trace": [trace_msg]}

async def executive_brief_node_async(state: AgentState) -> Dict[str, Any]:
    """Executive summary generation."""
    action_plan = state.get("action_plan", "")
    sentiment = state.get("sentiment_analysis", "")
    cross_impact = state.get("cross_account_impact", "")
    
    prompt = f"""Executive brief (60 words):

Current situation:
- Action: {action_plan[:100]}...
- Sentiment: {sentiment[:50]}...
- Cross-impact: {cross_impact[:50]}...

Format:
💰 Revenue at Risk: $X
⚡ AI Action: [action taken]
📊 Recommendation: [next step]"""

    start_time = time.time()
    response = await call_bedrock_async(prompt, max_tokens=200)
    duration = int((time.time() - start_time) * 1000)
    
    trace_msg = f"📊 Executive Agent: Generated brief ({duration}ms)"
    return {"executive_brief": response, "trace": [trace_msg]}

# CONCURRENT AGENT PIPELINE
async def trigger_agent_pipeline_concurrent(customer_id: str, risk_event: dict, broadcast_func):
    """Fully concurrent agent pipeline - handles multiple customers simultaneously."""
    pipeline_id = f"{customer_id}-{int(time.time() * 1000)}"
    risk_level = risk_event.get("risk_level", "HIGH")
    
    try:
        # 1. Instant UI feedback
        await broadcast_func("agent_triggered", {
            "pipeline_id": pipeline_id,
            "customer_id": customer_id,
            "message": f"⚡ Risk {risk_level} — AI agents processing...",
            "timestamp": time.time()
        })
        
        # 2. Get customer context (fast local operation)
        from knowledge_graph.graph_store import build_demo_graph, get_customer_context, format_context_for_llm
        G = build_demo_graph()
        context = get_customer_context(G, customer_id)
        formatted = format_context_for_llm(context)
        
        # 3. Router (instant - no LLM)
        await broadcast_func("agent_node_update", {
            "pipeline_id": pipeline_id,
            "node": "router", 
            "status": "running"
        })
        
        router_result = await router_node_async({"risk_event": risk_event})
        
        await broadcast_func("agent_node_update", {
            "pipeline_id": pipeline_id,
            "node": "router",
            "status": "completed",
            "output_preview": f"Route: {router_result['route']}",
            "duration_ms": 5
        })
        
        # 4. Build state
        state = {
            "risk_event": risk_event,
            "customer_context": formatted,
            **router_result
        }
        
        # 5. Churn agent (must complete first)
        await broadcast_func("agent_node_update", {
            "pipeline_id": pipeline_id,
            "node": "churn_agent", 
            "status": "running"
        })
        
        churn_start = time.time()
        churn_result = await churn_agent_node_async(state)
        churn_duration = int((time.time() - churn_start) * 1000)
        
        state.update(churn_result)
        
        await broadcast_func("agent_node_update", {
            "pipeline_id": pipeline_id,
            "node": "churn_agent",
            "status": "completed", 
            "output_preview": churn_result["action_plan"][:100] + "...",
            "duration_ms": churn_duration
        })
        
        # 6. Start all parallel agents
        parallel_nodes = [
            ("sentiment_agent", sentiment_agent_node_async),
            ("cross_account_agent", cross_account_agent_node_async), 
            ("generate_email", generate_email_node_async),
            ("executive_brief", executive_brief_node_async)
        ]
        
        # Signal all parallel nodes as running
        for node_name, _ in parallel_nodes:
            await broadcast_func("agent_node_update", {
                "pipeline_id": pipeline_id,
                "node": node_name,
                "status": "running"
            })
        
        # 7. Execute all parallel agents concurrently
        parallel_start = time.time()
        
        # Create tasks with node names
        tasks = []
        for node_name, node_func in parallel_nodes:
            task = asyncio.create_task(node_func(state))
            task.node_name = node_name  # Store node name on task
            tasks.append(task)
        
        # Wait for all parallel tasks with individual completion tracking
        for completed_task in asyncio.as_completed(tasks):
            result = await completed_task
            node_name = getattr(completed_task, 'node_name', 'unknown')
            state.update(result)
            
            # Get preview based on node type
            if node_name == "sentiment_agent":
                preview = result.get("sentiment_analysis", "")[:80]
            elif node_name == "cross_account_agent": 
                preview = result.get("cross_account_impact", "")[:80]
            elif node_name == "generate_email":
                preview = result.get("email_draft", "")[:80]
            elif node_name == "executive_brief":
                preview = result.get("executive_brief", "")[:80]
            else:
                preview = "Completed"
                
            await broadcast_func("agent_node_update", {
                "pipeline_id": pipeline_id,
                "node": node_name,
                "status": "completed",
                "output_preview": preview,
                "duration_ms": int((time.time() - parallel_start) * 1000)
            })
        
        total_duration = int((time.time() - parallel_start) * 1000)
        
        # 8. Final results
        trace_msgs = []
        for msg in state.get("trace", []):
            if hasattr(msg, "content"):
                trace_msgs.append(msg.content)
            else:
                trace_msgs.append(str(msg))
        
        await broadcast_func("agent_result", {
            "pipeline_id": pipeline_id,
            "customer_id": customer_id,
            "trace": trace_msgs,
            "action_plan": state.get("action_plan", ""),
            "sentiment_analysis": state.get("sentiment_analysis", ""),
            "cross_account_impact": state.get("cross_account_impact", ""),
            "email_draft": state.get("email_draft", ""),
            "executive_brief": state.get("executive_brief", ""),
            "total_duration_ms": total_duration
        })
        
        # 9. Produce to Kafka (feedback loop)
        asyncio.create_task(_produce_agent_action_async(customer_id, state))
        
        await broadcast_func("agent_flow_end", {
            "pipeline_id": pipeline_id,
            "customer_id": customer_id,
            "status": "completed",
            "total_duration_ms": total_duration
        })
        
        return state
        
    except Exception as e:
        await broadcast_func("agent_node_update", {
            "pipeline_id": pipeline_id,
            "node": "error",
            "status": "error",
            "output_preview": str(e)
        })
        
        await broadcast_func("agent_flow_end", {
            "pipeline_id": pipeline_id, 
            "customer_id": customer_id,
            "status": "error",
            "error": str(e)
        })
        
        raise e

async def _produce_agent_action_async(customer_id: str, state: dict):
    """Produce agent action to Kafka in background."""
    try:
        from datetime import datetime, timezone
        from config.settings import get_kafka_config, TOPICS
        from confluent_kafka import Producer
        import json
        
        action_event = {
            "customer_id": customer_id,
            "action": "retention_email_generated", 
            "status": "pending_approval",
            "revenue_at_risk": 12400,
            "confidence": 0.94,
            "action_plan": state.get("action_plan", "")[:200],
            "email_draft": state.get("email_draft", "")[:300],
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        
        # Run Kafka produce in thread pool
        loop = asyncio.get_event_loop()
        
        def _sync_produce():
            producer = Producer(get_kafka_config())
            producer.produce(
                TOPICS["agent_actions"],
                key=customer_id,
                value=json.dumps(action_event)
            )
            producer.flush()
        
        await loop.run_in_executor(None, _sync_produce)
        
    except Exception as e:
        print(f"Failed to produce agent action: {e}")

# Connection pool manager for concurrent requests
class ConcurrentAgentManager:
    def __init__(self, max_concurrent_pipelines=50):
        self.semaphore = asyncio.Semaphore(max_concurrent_pipelines)
        self.active_pipelines = {}
    
    async def process_customer(self, customer_id: str, risk_event: dict, broadcast_func):
        """Process customer with concurrency control."""
        async with self.semaphore:
            pipeline_id = f"{customer_id}-{int(time.time() * 1000)}"
            self.active_pipelines[pipeline_id] = {
                "customer_id": customer_id,
                "start_time": time.time(),
                "status": "running"
            }
            
            try:
                result = await trigger_agent_pipeline_concurrent(
                    customer_id, risk_event, broadcast_func
                )
                self.active_pipelines[pipeline_id]["status"] = "completed"
                return result
            except Exception as e:
                self.active_pipelines[pipeline_id]["status"] = "error"
                raise e
            finally:
                # Clean up after completion
                asyncio.create_task(self._cleanup_pipeline(pipeline_id))
    
    async def _cleanup_pipeline(self, pipeline_id: str):
        """Clean up pipeline data after delay."""
        await asyncio.sleep(60)  # Keep for 1 minute for debugging
        self.active_pipelines.pop(pipeline_id, None)
    
    def get_active_pipelines(self):
        """Get currently active pipelines."""
        return dict(self.active_pipelines)

# Global concurrent manager
AGENT_MANAGER = ConcurrentAgentManager(max_concurrent_pipelines=100)