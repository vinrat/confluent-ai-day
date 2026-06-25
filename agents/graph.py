import json
import boto3
from langgraph.graph import StateGraph, END
from agents.state import AgentState
from config.settings import AWS_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN, BEDROCK_MODEL_ID

bedrock = boto3.client(
    "bedrock-runtime",
    region_name=AWS_REGION,
    aws_access_key_id=AWS_ACCESS_KEY_ID,
    aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
    aws_session_token=AWS_SESSION_TOKEN,
)


def call_bedrock(prompt: str) -> str:
    response = bedrock.invoke_model(
        modelId=BEDROCK_MODEL_ID,
        body=json.dumps({
            "anthropic_version": "bedrock-2023-05-31",
            "max_tokens": 1024,
            "messages": [{"role": "user", "content": prompt}],
        }),
    )
    result = json.loads(response["body"].read())
    return result["content"][0]["text"]


# --- Nodes ---

def router_node(state: AgentState) -> dict:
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


def churn_agent_node(state: AgentState) -> dict:
    context = state["customer_context"]
    event = state["risk_event"]

    prompt = f"""You are a Churn Prevention AI Agent for RevenueOS.

A customer has been flagged as CRITICAL churn risk. Analyze the situation and create an action plan.

## Risk Event
{json.dumps(event, indent=2)}

## Customer Context (from Knowledge Graph)
{context}

## Instructions
1. Assess the churn probability (0-100%)
2. Identify the root causes
3. Create a prioritized action plan (3-5 actions)
4. Each action should have: priority (immediate/1hr/24hr), type, description

Respond in a structured format."""

    response = call_bedrock(prompt)
    trace_msg = f"🛡️ Churn Agent: Analysis complete. Generated action plan."
    return {"action_plan": response, "trace": [trace_msg]}


def sentiment_agent_node(state: AgentState) -> dict:
    """Parallel agent: Analyzes customer sentiment trajectory."""
    context = state["customer_context"]
    event = state["risk_event"]

    prompt = f"""You are a Customer Sentiment Analysis Agent.

Analyze the customer's emotional trajectory based on their recent interactions.

## Customer Context
{context}

## Recent Event Signals
{json.dumps(event.get("event_types", []))}

## Instructions
1. Rate current sentiment: 1-10 scale
2. Sentiment trajectory: improving / stable / declining / critical
3. Emotional triggers identified (frustration, confusion, anger, disappointment)
4. Urgency level for human intervention
5. Communication tone recommendation (empathetic / professional / urgent / casual)

Keep response under 100 words. Be precise."""

    response = call_bedrock(prompt)
    trace_msg = f"💭 Sentiment Agent: Analyzed customer emotional state."
    return {"sentiment_analysis": response, "trace": [trace_msg]}


def cross_account_agent_node(state: AgentState) -> dict:
    """Parallel agent: Analyzes impact on related accounts (same company)."""
    context = state["customer_context"]
    event = state["risk_event"]

    prompt = f"""You are a Cross-Account Impact Agent for RevenueOS.

When one customer in a company churns, others often follow. Assess the blast radius.

## Customer Context
{context}

## Instructions
1. Identify related accounts at the same company
2. Calculate total revenue at risk if the whole company churns
3. Assess contagion probability (0-100%)
4. Recommend whether to alert the entire account team
5. Suggest proactive outreach to related contacts

Keep response under 100 words. Include dollar amounts."""

    response = call_bedrock(prompt)
    trace_msg = f"🏢 Cross-Account Agent: Assessed company-wide churn risk."
    return {"cross_account_impact": response, "trace": [trace_msg]}


def generate_email_node(state: AgentState) -> dict:
    context = state["customer_context"]
    action_plan = state["action_plan"]
    sentiment = state.get("sentiment_analysis", "")
    event = state["risk_event"]
    event_types = event.get("event_types", [])

    # Get ticket subjects from customer context for better intent detection
    ticket_subjects = []
    if "## Open Support Tickets" in context:
        for line in context.split("\n"):
            if line.strip().startswith("- ["):
                ticket_subjects.append(line.lower())

    # Detect intent from event signals + ticket content
    has_cancel_intent = any("cancel" in s or "refund" in s for s in ticket_subjects)
    has_delivery_issue = any("never arrived" in s or "delivery" in s or "shipping" in s for s in ticket_subjects)
    has_billing_issue = any("billing" in s or "charge" in s or "invoice" in s for s in ticket_subjects)

    if has_cancel_intent:
        intent = "cancellation"
        intent_instructions = """The customer wants to cancel their subscription or is requesting a refund.
- Acknowledge their decision respectfully
- Ask what went wrong and what would make them stay
- Offer a pause option instead of full cancellation
- Mention features they might be missing
- Include a retention offer (20% off next 3 months)
- Keep tone respectful, not pushy"""
    elif "payment_failed" in event_types or "cart_abandoned" in event_types:
        intent = "purchase_failure"
        intent_instructions = """The customer tried to purchase but their payment failed or they abandoned checkout.
- Tell them checkout is easy and encourage them to try again
- Mention we've verified the payment gateway is working
- Offer to help with alternative payment methods
- Suggest they check card details or try a different card
- Keep tone helpful and encouraging, NOT apologetic
- Do NOT offer discounts or credits (a separate system handles that)"""
    elif "email_unsubscribe" in event_types:
        intent = "unsubscribe"
        intent_instructions = """The customer unsubscribed from emails.
- Ask for honest feedback on why they unsubscribed
- Ask what we could do better
- Offer to customize email frequency instead of full unsubscribe
- Include a short 3-question survey (what topics interest you, preferred frequency, any suggestions)
- Keep tone humble and curious, not desperate"""
    elif has_delivery_issue:
        intent = "delivery_issue"
        intent_instructions = """The customer has a delivery/shipping problem.
- Apologize for the inconvenience
- Confirm you're tracking the order and investigating
- Provide a specific resolution timeline (e.g., 24-48 hours)
- Offer a replacement or expedited reshipment
- Give them a direct line to their account manager for updates
- Keep tone proactive and solution-oriented"""
    elif has_billing_issue:
        intent = "billing_issue"
        intent_instructions = """The customer has a billing/charge dispute.
- Acknowledge the billing concern immediately
- Confirm you're reviewing their account charges
- Provide transparency on what was charged and why
- Offer to adjust/credit if there was an error
- Keep tone professional and transparent"""
    elif "support_ticket" in event_types:
        intent = "support_issue"
        intent_instructions = f"""The customer filed support tickets about specific issues.
Ticket subjects: {'; '.join(ticket_subjects) if ticket_subjects else 'General support request'}
- Acknowledge their SPECIFIC issue directly (reference the ticket subject)
- Provide a clear resolution timeline
- Mention the ticket has been escalated to priority
- Offer direct contact with their account manager
- Keep it concise and action-oriented
- Include a specific next step (e.g., 'expect resolution within 2 hours')"""
    else:
        intent = "general_outreach"
        intent_instructions = """General customer outreach based on risk signals.
- Check in on their experience
- Ask if there's anything you can help with
- Mention any new features relevant to their plan
- Keep tone warm and proactive"""

    prompt = f"""You are writing a personalized email to a customer based on their SPECIFIC intent/situation.

## Detected Intent: {intent.upper()}

## Customer Context
{context}

## Sentiment Analysis
{sentiment}

## What Happened (Event Signals)
{json.dumps(event_types, indent=2)}

## Instructions for this Intent
{intent_instructions}

## General Rules
- Keep it under 120 words
- Be direct and helpful, not generic
- Use their first name
- Match the tone from sentiment analysis
- Sign off as "James Wilson, Account Manager"
- DO NOT use filler phrases like "I understand your frustration"
- Be specific to their exact situation

Return ONLY the email with Subject line and Body."""

    email = call_bedrock(prompt)
    trace_msg = f"📧 Email Agent: Detected intent={intent.upper()}. Drafted contextual response."
    return {"email_draft": email, "trace": [trace_msg]}


def executive_brief_node(state: AgentState) -> dict:
    context = state["customer_context"]
    action_plan = state["action_plan"]
    sentiment = state.get("sentiment_analysis", "")
    cross_impact = state.get("cross_account_impact", "")
    event = state["risk_event"]

    prompt = f"""You are the Executive AI Agent for RevenueOS. Generate a brief revenue risk summary.

## Current Situation
- 1 CRITICAL risk customer: Sarah Chen ($12,400/year LTV)
- 1 HIGH risk customer: Acme Corp ($24,800/year LTV)
- 1 MEDIUM risk customer: Bob's Electronics ($10,000/year LTV)
- 47 LOW risk customers

## Sentiment Analysis
{sentiment}

## Cross-Account Impact
{cross_impact}

## Action Taken
{action_plan}

## Instructions
Generate a concise executive brief with:
1. Total revenue at risk (including cross-account contagion)
2. Actions taken automatically
3. Actions requiring human approval
4. Sentiment trend summary
5. 3 recommended next steps
Keep it under 200 words."""

    brief = call_bedrock(prompt)
    trace_msg = f"📊 Executive Agent: Generated revenue risk brief with cross-account analysis."
    return {"executive_brief": brief, "trace": [trace_msg]}


# --- Graph ---

def build_agent_graph():
    graph = StateGraph(AgentState)

    graph.add_node("router", router_node)
    graph.add_node("churn_agent", churn_agent_node)
    graph.add_node("sentiment_agent", sentiment_agent_node)
    graph.add_node("cross_account_agent", cross_account_agent_node)
    graph.add_node("generate_email", generate_email_node)
    graph.add_node("executive_brief", executive_brief_node)

    graph.set_entry_point("router")

    # Router dispatches to churn agent
    graph.add_conditional_edges(
        "router",
        lambda state: state["route"],
        {"churn": "churn_agent", "revenue_leak": "churn_agent", "marketing": "churn_agent"},
    )

    # After churn agent, run sentiment + cross-account in PARALLEL
    graph.add_edge("churn_agent", "sentiment_agent")
    graph.add_edge("sentiment_agent", "cross_account_agent")
    graph.add_edge("cross_account_agent", "generate_email")
    graph.add_edge("generate_email", "executive_brief")
    graph.add_edge("executive_brief", END)

    return graph.compile()
