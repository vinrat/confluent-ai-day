# RevenueOS Agentic AI Architecture

## Overview

RevenueOS consists of two independent AI pipelines:

1. **Support RAG Pipeline**
2. **Retention SOP Pipeline**

Both pipelines are powered by Kafka, Flink SQL, Streaming Agents, MCP, and Qdrant.

---

# 1. Support RAG Pipeline

```mermaid
flowchart LR

A[Customer Support Ticket] --> B[Kafka Topic<br/>support.tickets.v3]

B --> C[Flink SQL<br/>Enrichment]

C --> D[Kafka Topic<br/>rag.requests.v1]

D --> E[RevenueOS Support Agent]

E --> F[MCP Tool<br/>search_policy_documents]

F --> G[Qdrant Vector Database]

G --> H[Company Policies]

H --> E

E --> I[Kafka Topic<br/>support.responses.v1]

I --> J[Customer Response]
```

---

## Support Pipeline Flow

1. Customer submits a support ticket.
2. Kafka receives the event.
3. Flink enriches the ticket with customer information.
4. The enriched request is published to `rag.requests.v1`.
5. RevenueOS Support Agent invokes `search_policy_documents`.
6. MCP searches Qdrant.
7. Relevant policy documents are retrieved.
8. The Support Agent generates the answer.
9. Response is written to `support.responses.v1`.

---

# 2. Revenue Protection / SOP Pipeline

```mermaid
flowchart LR

A[Customer Events]

A --> B1[Support Tickets]
A --> B2[Payment Failures]
A --> B3[Cancellation Request]
A --> B4[Email Unsubscribes]

B1 --> C
B2 --> C
B3 --> C
B4 --> C

C[Flink SQL<br/>Risk Scoring & Enrichment]

C --> D[customer.risk.scores]

D --> E[Flink SQL Routing]

E --> F[rag.retention.tickets.v1]

F --> G[RevenueOS Retention Agent]

G --> H[MCP Tool<br/>search_policy_documents]

H --> I[Qdrant SOP Repository]

I --> J[Retention SOPs]

J --> G

G --> K[retention.responses.v1]

K --> L[Action Agent]

L --> M[Generate Email]

M --> N[Manager Approval (HITL)]

N --> O[SendGrid / SES / SFMC]

O --> P[Customer]
```

---

## Retention Pipeline Flow

1. Customer events continuously stream into Kafka.
2. Flink calculates customer risk in real time.
3. High-risk customers are routed to `rag.retention.tickets.v1`.
4. RevenueOS Retention Agent retrieves relevant SOPs.
5. MCP performs semantic search against Qdrant.
6. The agent determines the next retention action.
7. Action is published to `retention.responses.v1`.
8. A downstream Email Agent generates a personalized email.
9. Manager approves the action (Human-in-the-Loop).
10. Email is sent automatically.

---

# Technologies Used

| Layer             | Technology                   |
| ----------------- | ---------------------------- |
| Event Streaming   | Confluent Cloud              |
| Messaging         | Apache Kafka                 |
| Stream Processing | Apache Flink SQL             |
| Governance        | Schema Registry              |
| AI Runtime        | Streaming Agents             |
| Retrieval         | MCP                          |
| Vector Database   | Qdrant                       |
| Semantic Search   | Embeddings                   |
| Knowledge Base    | Company Policies & SOPs      |
| Email             | SendGrid / Amazon SES / SFMC |
| Human Approval    | HITL Workflow                |

---

# End-to-End Architecture

```mermaid
flowchart TB

Producer[Python Producer]

Producer --> Kafka[(Kafka Topics)]

Kafka --> Flink[Flink SQL]

Flink --> Support[Support RAG Pipeline]

Flink --> Retention[Retention SOP Pipeline]

Support --> MCP1[MCP]

Retention --> MCP2[MCP]

MCP1 --> Qdrant[(Qdrant)]

MCP2 --> Qdrant

Qdrant --> Support

Qdrant --> Retention

Support --> SupportTopic[support.responses.v1]

Retention --> ActionTopic[retention.responses.v1]

ActionTopic --> EmailAgent[Email Agent]

EmailAgent --> Approval[Manager Approval]

Approval --> Email[Customer Email]

SupportTopic --> Dashboard[Support Dashboard]

Email --> Dashboard
```

---

# Key Confluent Features Demonstrated

* Apache Kafka Event Streaming
* Apache Flink SQL
* Stream Enrichment
* Event Routing
* Window Aggregation
* Schema Governance
* Streaming Agents
* AI Model Inference
* Retrieval-Augmented Generation (RAG)
* MCP Tool Integration
* Vector Search (Qdrant)
* Human-in-the-Loop (HITL)
* Event-Driven Architecture
* Real-Time Revenue Protection
* Agentic AI
