---
title: Implementing the Saga Pattern for State Rollbacks in AI Agents
published: true
tags: python, ai, architecture, devops
---

# Implementing the Saga Pattern for State Rollbacks in AI Agents

🚨 Picture this: It's 2:14 AM on a Tuesday. Your autonomous procurement agent is tasked with onboarding an enterprise client.

* **Node 1** provisions seats in your identity provider (Okta).
* **Node 2** spins up a dedicated database tenant in AWS RDS.
* **Node 3** charges the customer $12,000 via Stripe.
* **Node 4** generates enterprise encryption keys via an on-prem HSM...

...and Node 4 times out. The agent raises an unhandled `ToolExecutionError`, the execution graph crashes, and the workflow dies. 💥

Your customer was billed $12,000, their tenant is burning AWS cloud spend, but their workspace is half-baked and completely unusable. You have just created a **distributed zombie state**.

Traditional database ACID transactions can't save you here. When agents interact across third-party SaaS APIs, cloud platforms, and internal services, two-phase commits (2PC) are impossible. 

To build resilient, production-grade autonomous systems, we need a battle-tested distributed systems pattern: **The Saga Pattern** 🛠️.

---

## 🧠 Why Multi-Agent Workflows Break Distributed State

Traditional transactional boundaries stop at your database connection pool. When an LLM agent executes multi-step chains, it operates across independent, heterogeneous boundaries:

```text
[Identity API] ──▶ [Cloud Infra] ──▶ [Stripe API] ──▶ [Slack Webhook]
```

There is no global `BEGIN TRANSACTION` or `ROLLBACK` spanning external REST APIs.

In microservices, a **Saga** is a sequence of local transactions. Each transaction updates state within a single service. If a step fails, the coordinator triggers **compensating transactions** in reverse order to undo earlier side effects:

```text
Forward Flow:       [Create User]  ──▶  [Provision DB]  ──▶  [Charge Card (FAILS)]
                          │                    │                     │
Compensating Flow:  [Delete User]  ◀──  [Tear Down DB]  ◀────────────┘
```

Because LLM workflows are inherently probabilistic—prone to bad tool inputs, rate limits, or context hallucination—deterministic rollback handling is non-negotiable.

---

## ⚡ Architecture: Orchestrated Sagas in Agent Workflows

While microservices often use *Choreography* (event-driven messaging), multi-agent systems thrive on **Orchestration**. We want explicit state control, deterministic inspection, and centralized error handling.

### Core Tenets of Agentic Sagas

1. **Forward Actions with Bound Compensations**: Whenever a tool mutates state, it returns its result along with an explicit compensation signature (and input payload) pushed onto a LIFO (Last-In, First-Out) stack.
2. **Strict Idempotency**: Network retries happen. Compensating actions must be safely executable multiple times without compounding side effects.
3. **Append-Only Journaling**: State journals capture every intent and compensation checkpoint to survive coordinator process restarts.
4. **Dead-Letter / Human-in-the-Loop (HITL)**: Irreversible operations (e.g., sending emails or wire transfers) must freeze forward execution and require human confirmation before irreversible execution.

---

## 🛠️ Code Implementation: Building a LangGraph Saga Coordinator

Let's implement a minimal, fully functional Saga orchestrator in Python using modern typed dictionaries. We'll simulate a 3-step provisioning pipeline where the final step encounters a simulated network failure.

```python
import operator
from typing import Annotated, Any, Dict, List, Optional
from typing_extensions import TypedDict
from langgraph.graph import StateGraph, END

# 📌 Define Saga Action & Compensation State
class CompensatingAction(TypedDict):
    step_name: str
    rollback_fn: str
    payload: Dict[str, Any]

class AgentSagaState(TypedDict):
    workspace_id: str
    status: str
    error: Optional[str]
    # LIFO stack of compensation actions
    compensation_stack: Annotated[List[CompensatingAction], operator.add]

# 🛠️ Simulated External Services
def provision_identity(state: AgentSagaState) -> Dict[str, Any]:
    print(f"🚀 [Step 1] Creating Okta workspace: {state['workspace_id']}")
    # Forward execution succeeded; register its inverse action
    comp_action: CompensatingAction = {
        "step_name": "provision_identity",
        "rollback_fn": "deprovision_identity",
        "payload": {"workspace_id": state["workspace_id"]}
    }
    return {"compensation_stack": [comp_action], "status": "in_progress"}

def provision_database(state: AgentSagaState) -> Dict[str, Any]:
    print(f"🚀 [Step 2] Allocating AWS RDS tenant for: {state['workspace_id']}")
    comp_action: CompensatingAction = {
        "step_name": "provision_database",
        "rollback_fn": "tear_down_database",
        "payload": {"tenant_id": f"rds-{state['workspace_id']}"}
    }
    return {"compensation_stack": [comp_action], "status": "in_progress"}

def process_billing(state: AgentSagaState) -> Dict[str, Any]:
    print(f"⚡ [Step 3] Charging card for: {state['workspace_id']}...")
    # Simulate upstream timeout or failure
    raise ConnectionResetError("Stripe API Gateway 504: Request timed out.")

# 💡 Centralized Rollback Engine
def rollback_node(state: AgentSagaState) -> Dict[str, Any]:
    print("\n🚨 Initiating Saga Rollback Engine (LIFO Order)... 🚨")
    stack = state.get("compensation_stack", [])
    
    # Pop and execute compensations in reverse order
    for comp in reversed(stack):
        fn_name = comp["rollback_fn"]
        payload = comp["payload"]
        print(f"⏪ Executing compensation [{fn_name}] with params: {payload}")
        # In production: dynamically resolve and invoke your registered tool functions
    
    return {"status": "rolled_back", "compensation_stack": []}

# 📌 Error Router Function
def route_billing_outcome(state: AgentSagaState) -> str:
    if state.get("error"):
        return "rollback_node"
    return END
```

### Constructing the Graph with Fallback Routing

Now, connect the forward path and wire any uncaught step errors directly into the `rollback_node`:

```python
workflow = StateGraph(AgentSagaState)

# Register Nodes
workflow.add_node("provision_identity", provision_identity)
workflow.add_node("provision_database", provision_database)
workflow.add_node("process_billing", process_billing)
workflow.add_node("rollback_node", rollback_node)

# Define Workflow Flow
workflow.set_entry_point("provision_identity")
workflow.add_edge("provision_identity", "provision_database")
workflow.add_edge("provision_database", "process_billing")

# Error interception wrapper (or custom node condition)
def safe_billing_step(state: AgentSagaState) -> Dict[str, Any]:
    try:
        return process_billing(state)
    except Exception as exc:
        return {"error": str(exc)}

workflow.add_node("safe_billing", safe_billing_step)
workflow.add_edge("provision_database", "safe_billing")
workflow.add_conditional_edges(
    "safe_billing",
    route_billing_outcome,
    {"rollback_node": "rollback_node", END: END}
)
workflow.add_edge("rollback_node", END)

app = workflow.compile()
```

### Execution Output

When we run this workflow with a sample payload:

```python
initial_state = {
    "workspace_id": "acme-corp-prod",
    "status": "started",
    "error": None,
    "compensation_stack": []
}

app.invoke(initial_state)
```

The terminal prints the forward progress followed by the safe, deterministic unwind:

```bash
🚀 [Step 1] Creating Okta workspace: acme-corp-prod
🚀 [Step 2] Allocating AWS RDS tenant for: acme-corp-prod
⚡ [Step 3] Charging card for: acme-corp-prod...

🚨 Initiating Saga Rollback Engine (LIFO Order)... 🚨
⏪ Executing compensation [tear_down_database] with params: {'tenant_id': 'rds-acme-corp-prod'}
⏪ Executing compensation [deprovision_identity] with params: {'workspace_id': 'acme-corp-prod'}
```

---

## 💡 Key Takeaways for Production Agent Engineers

* **Design for failures from Day 1**: An autonomous agent will eventually trigger a tool with invalid inputs or hit external API downtime.
* **Compensations must be Idempotent**: If your rollback step encounters a network hiccup, retrying the rollback must never delete extra resources or double-refund.
* **Keep Track of Forward-Only Side Effects**: Never allow an agent to fire irreversible external side effects (like SMS or transactional push notifications) without explicit human confirmation before the action runs.

---

💬 **Over to you:** How are you currently managing dirty state when multi-step agent actions fail in your pipelines? Are you using Sagas, checkpointers, or manual DB recovery scripts? Let's discuss in the comments below!