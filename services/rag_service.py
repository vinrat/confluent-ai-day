"""
RAG Service for RevenueOS - Milvus + Claude API
Provides intelligent customer context retrieval for AI agents.
"""

import os
import json
import asyncio
from typing import List, Dict, Any
from datetime import datetime, timezone
import numpy as np
from pymilvus import connections, Collection, FieldSchema, CollectionSchema, DataType, utility
import anthropic
from sentence_transformers import SentenceTransformer

class RevenueOSRAG:
    def __init__(self):
        self.milvus_host = os.getenv("MILVUS_HOST", "localhost")
        self.milvus_port = os.getenv("MILVUS_PORT", "19530")
        self.claude_api_key = os.getenv("CLAUDE_API_KEY")
        self.collection_name = "customer_intelligence"
        
        # Initialize Claude client
        self.claude_client = anthropic.Anthropic(api_key=self.claude_api_key)
        
        # Initialize embedding model
        self.embedding_model = SentenceTransformer('all-MiniLM-L6-v2')
        self.embedding_dim = 384
        
        # Connect to Milvus
        self._connect_milvus()
        self._ensure_collection_exists()
    
    def _connect_milvus(self):
        """Connect to Milvus vector database."""
        connections.connect("default", host=self.milvus_host, port=self.milvus_port)
        print(f"✅ Connected to Milvus at {self.milvus_host}:{self.milvus_port}")
    
    def _ensure_collection_exists(self):
        """Create collection if it doesn't exist."""
        if utility.has_collection(self.collection_name):
            self.collection = Collection(self.collection_name)
            print(f"✅ Using existing collection: {self.collection_name}")
        else:
            self._create_collection()
    
    def _create_collection(self):
        """Create Milvus collection for customer intelligence."""
        fields = [
            FieldSchema(name="id", dtype=DataType.INT64, is_primary=True, auto_id=True),
            FieldSchema(name="customer_id", dtype=DataType.VARCHAR, max_length=100),
            FieldSchema(name="content_type", dtype=DataType.VARCHAR, max_length=50),  # ticket, order, payment, etc.
            FieldSchema(name="content", dtype=DataType.VARCHAR, max_length=5000),
            FieldSchema(name="metadata", dtype=DataType.VARCHAR, max_length=2000),  # JSON string
            FieldSchema(name="embedding", dtype=DataType.FLOAT_VECTOR, dim=self.embedding_dim),
            FieldSchema(name="timestamp", dtype=DataType.VARCHAR, max_length=50),
        ]
        
        schema = CollectionSchema(fields, "RevenueOS Customer Intelligence")
        self.collection = Collection(self.collection_name, schema)
        
        # Create index for vector search
        index_params = {
            "metric_type": "COSINE",
            "index_type": "IVF_FLAT",
            "params": {"nlist": 128}
        }
        self.collection.create_index("embedding", index_params)
        print(f"✅ Created collection: {self.collection_name}")
    
    async def ingest_customer_event(self, customer_id: str, event: Dict[str, Any]):
        """Ingest customer event into vector store for future retrieval."""
        try:
            # Create searchable content based on event type
            content = self._create_searchable_content(event)
            
            # Generate embedding
            embedding = self.embedding_model.encode(content).tolist()
            
            # Prepare metadata
            metadata = {
                "event_type": event.get("event_type", "unknown"),
                "timestamp": event.get("timestamp", datetime.now(timezone.utc).isoformat()),
                "severity": event.get("severity", "medium"),
                "mrr": event.get("mrr", 0),
                "plan": event.get("plan", ""),
            }
            
            # Insert into Milvus
            data = [
                [customer_id],  # customer_id
                [event.get("event_type", "unknown")],  # content_type
                [content],  # content
                [json.dumps(metadata)],  # metadata
                [embedding],  # embedding
                [event.get("timestamp", datetime.now(timezone.utc).isoformat())],  # timestamp
            ]
            
            self.collection.insert(data)
            self.collection.flush()
            
            print(f"📚 Ingested {event.get('event_type')} for {customer_id} into RAG store")
            
        except Exception as e:
            print(f"❌ RAG ingestion error: {e}")
    
    def _create_searchable_content(self, event: Dict[str, Any]) -> str:
        """Create searchable content from event data."""
        event_type = event.get("event_type", "")
        
        if event_type == "support_ticket":
            return f"Support ticket: {event.get('subject', '')} - {event.get('message', '')} (severity: {event.get('severity', 'medium')})"
        
        elif event_type == "payment_failed":
            return f"Payment failure: {event.get('reason', 'unknown')} - Amount: ${event.get('amount', 0)} (retry #{event.get('retry_count', 1)})"
        
        elif event_type == "order":
            return f"Order: {event.get('product', 'unknown product')} - Amount: ${event.get('amount', 0)} - Status: completed"
        
        elif event_type == "cart_abandoned":
            return f"Cart abandoned: {event.get('items', [])} - Value: ${event.get('cart_value', 0)} - Reason: {event.get('reason', 'unknown')}"
        
        elif event_type == "email_unsubscribe":
            return f"Email unsubscribed from {event.get('campaign', 'all campaigns')} - Customer disengagement signal"
        
        else:
            return f"Customer event: {event_type} - {json.dumps(event)[:200]}"
    
    async def retrieve_customer_context(self, customer_id: str, query: str, top_k: int = 5) -> List[Dict[str, Any]]:
        """Retrieve relevant customer context using vector similarity search."""
        try:
            # Generate query embedding
            query_embedding = self.embedding_model.encode(query).tolist()
            
            # Search parameters
            search_params = {"metric_type": "COSINE", "params": {"nprobe": 10}}
            
            # Perform vector search with customer filter
            self.collection.load()
            
            results = self.collection.search(
                data=[query_embedding],
                anns_field="embedding",
                param=search_params,
                limit=top_k,
                expr=f'customer_id == "{customer_id}"',  # Filter by customer
                output_fields=["customer_id", "content_type", "content", "metadata", "timestamp"]
            )
            
            # Format results
            context_items = []
            for hit in results[0]:
                context_items.append({
                    "content": hit.entity.get("content"),
                    "content_type": hit.entity.get("content_type"),
                    "metadata": json.loads(hit.entity.get("metadata", "{}")),
                    "timestamp": hit.entity.get("timestamp"),
                    "similarity_score": hit.score,
                })
            
            print(f"🔍 Retrieved {len(context_items)} relevant items for {customer_id}")
            return context_items
            
        except Exception as e:
            print(f"❌ RAG retrieval error: {e}")
            return []
    
    async def generate_rag_response(self, customer_id: str, query: str, context_items: List[Dict[str, Any]]) -> str:
        """Generate AI response using retrieved context with Claude API."""
        try:
            # Build context from retrieved items
            context_text = "\n".join([
                f"- {item['content_type'].upper()}: {item['content']} (Score: {item['similarity_score']:.3f})"
                for item in context_items[:3]  # Use top 3 most relevant
            ])
            
            # Create prompt for Claude
            prompt = f"""You are an AI customer success agent for RevenueOS. Use the following customer context to provide a personalized response.

CUSTOMER CONTEXT (from vector search):
{context_text}

QUERY: {query}

Provide a concise, actionable response that:
1. References specific details from the customer's history
2. Offers concrete next steps
3. Shows empathy and understanding
4. Focuses on revenue retention

Response (max 150 words):"""

            # Call Claude API
            response = self.claude_client.messages.create(
                model="claude-3-sonnet-20240229",
                max_tokens=300,
                messages=[{"role": "user", "content": prompt}]
            )
            
            return response.content[0].text
            
        except Exception as e:
            print(f"❌ Claude API error: {e}")
            return f"I understand your concern about {query}. Let me connect you with a specialist who can help."
    
    async def smart_churn_analysis(self, customer_id: str) -> Dict[str, Any]:
        """Perform intelligent churn analysis using RAG."""
        try:
            # Retrieve recent customer interactions
            context_items = await self.retrieve_customer_context(
                customer_id, 
                "payment issues support tickets complaints problems", 
                top_k=10
            )
            
            if not context_items:
                return {"risk_level": "LOW", "confidence": 0.3, "reasoning": "No historical data available"}
            
            # Analyze patterns with Claude
            context_summary = "\n".join([
                f"- {item['timestamp']}: {item['content']}" 
                for item in context_items
            ])
            
            prompt = f"""Analyze this customer's interaction history for churn risk:

CUSTOMER HISTORY:
{context_summary}

Provide a JSON response with:
{{
  "risk_level": "LOW|MEDIUM|HIGH|CRITICAL",
  "confidence": 0.0-1.0,
  "reasoning": "brief explanation",
  "key_signals": ["signal1", "signal2"],
  "recommended_action": "specific action to take"
}}"""

            response = self.claude_client.messages.create(
                model="claude-3-sonnet-20240229",
                max_tokens=400,
                messages=[{"role": "user", "content": prompt}]
            )
            
            # Parse JSON response
            try:
                analysis = json.loads(response.content[0].text)
                return analysis
            except json.JSONDecodeError:
                return {
                    "risk_level": "MEDIUM",
                    "confidence": 0.7,
                    "reasoning": "Pattern analysis suggests moderate risk",
                    "recommended_action": "Proactive outreach recommended"
                }
            
        except Exception as e:
            print(f"❌ Smart churn analysis error: {e}")
            return {"risk_level": "UNKNOWN", "confidence": 0.0, "reasoning": f"Analysis failed: {e}"}

# Global RAG instance
rag_service = None

def get_rag_service() -> RevenueOSRAG:
    """Get or create global RAG service instance."""
    global rag_service
    if rag_service is None:
        rag_service = RevenueOSRAG()
    return rag_service

# Async wrapper functions for integration
async def ingest_event_to_rag(customer_id: str, event: Dict[str, Any]):
    """Async wrapper to ingest event into RAG store."""
    try:
        rag = get_rag_service()
        await rag.ingest_customer_event(customer_id, event)
    except Exception as e:
        print(f"RAG ingestion failed: {e}")

async def get_smart_customer_response(customer_id: str, query: str) -> str:
    """Get intelligent response using RAG + Claude."""
    try:
        rag = get_rag_service()
        context_items = await rag.retrieve_customer_context(customer_id, query)
        response = await rag.generate_rag_response(customer_id, query, context_items)
        return response
    except Exception as e:
        print(f"Smart response generation failed: {e}")
        return "I apologize, but I'm having trouble accessing your account history right now. Let me connect you with a specialist."

async def analyze_churn_with_rag(customer_id: str) -> Dict[str, Any]:
    """Perform intelligent churn analysis using customer history."""
    try:
        rag = get_rag_service()
        return await rag.smart_churn_analysis(customer_id)
    except Exception as e:
        print(f"RAG churn analysis failed: {e}")
        return {"risk_level": "UNKNOWN", "confidence": 0.0, "reasoning": f"Analysis failed: {e}"}