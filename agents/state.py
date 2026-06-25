from typing import TypedDict, Annotated, Literal
from langgraph.graph.message import add_messages


class AgentState(TypedDict):
    # Input
    risk_event: dict
    # Knowledge graph context
    customer_context: str
    # Router decision
    route: Literal["churn", "revenue_leak", "marketing"]
    # Agent reasoning trace (for UI display)
    trace: Annotated[list, add_messages]
    # Final action plan
    action_plan: str
    # Sentiment analysis
    sentiment_analysis: str
    # Cross-account impact
    cross_account_impact: str
    # Generated email
    email_draft: str
    # Executive summary
    executive_brief: str
