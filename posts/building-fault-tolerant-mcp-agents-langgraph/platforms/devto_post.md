---
title: Building Resilient MCP Agents with LangGraph: Stop Tool Call Failures
published: false
tags: python, ai, architecture, opensource
---

🚨 It was 3:15 AM on a Sunday when our production customer-support agent triggered an automated postmortem alert.

A downstream analytics tool hosted behind an Anthropic Model Context Protocol (MCP) server hit a transient TCP timeout. Instead of failing gracefully, the raw JSON-RPC transport error bubbled straight into the LLM context window as an unhandled string:

```json
{"jsonrpc": "2.0", "error": {"code": -32000, "message": "Server disconnect: connection reset by peer"}, "id": 42}
```

The LLM inspected this string, interpreted it as an operator prompt instruction, hallucinated that the user was requesting a schema reset, and began orchestrating destructive maintenance routines.

The Model Context Protocol (MCP) standardizes how agents discover tools and resources. But when transitioning from local prototypes to production microservices, **raw MCP tool calling is notoriously brittle**. Today, we'll architect a fault-tolerant agent pipeline using **LangGraph** and **Pydantic** interceptors to isolate failures and maintain self-healing workflows.

---

### ⚡ Why Raw MCP Tool Calling Fails in Production

MCP offloads orchestration, lifecycle persistence, and fault tolerance entirely to the host application. In high-traffic setups, three problems regularly emerge:

1. **Dynamic Schema Drift & Malformed Payloads:** LLMs frequently omit required parameters or invent invalid enum values. Passing invalid JSON directly across the MCP transport wastes tokens and triggers cascading failures.
2. **Context Poisoning via Raw Errors:** Raw JSON-RPC errors dumped into conversational memory confuse the model, prompting hallucinatory loops.
3. **Lost In-Flight State:** If a worker pod crashes mid-call, stateless agents lose the interaction history, leading to orphan resources or duplicate execution.

---

### 🛠️ The Architecture: Resilient LangGraph State Machine

To tame MCP integrations, we place a deterministic state machine in front of the transport layer:

```
┌─────────────────┐       Validate        ┌───────────────────────┐
│   LLM Decision  │ ────────────────────► │  Pydantic Interceptor │
└─────────────────┘                       └───────────┬───────────┘
         ▲                                            │ Valid
         │ Feedback Loop                              ▼
┌────────┴────────┐       JSON-RPC        ┌───────────────────────┐
│ Corrective Node │ ◄───────────────────  │    MCP Client Exec    │
└─────────────────┘        (Retry)        └───────────────────────┘
```

* **Pydantic Pre-flight Interceptors:** Parse and validate LLM tool payloads against dynamic Pydantic schemas *before* hitting the network.
* **Stateful Checkpointing:** Save graph state via `MemorySaver` (or `PostgresSaver` in production) to enable deterministic recovery.
* **Automated Corrective Routing:** Catch transport errors and schema mismatches, formatting them into polite steering prompts for the LLM to self-correct.

---

### 🚀 Implementation: Building the Resilient Workflow

Let's write a robust LangGraph implementation in Python.

#### 1. Define Agent State and Tool Schemas

```python
from typing import Annotated, Literal, TypedDict
from pydantic import BaseModel, Field, ValidationError
from langgraph.graph import StateGraph, START, END
from langgraph.graph.message import add_messages
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage, BaseMessage

# 📌 Strict Pydantic contract matching our MCP server tool
class QueryCustomerSchema(BaseModel):
    customer_id: str = Field(..., pattern=r"^CUST-[0-9]{4}$")
    include_pii: bool = Field(default=False)

class AgentState(TypedDict):
    messages: Annotated[list[BaseMessage], add_messages]
    retry_count: int
    last_tool_call: dict | None
```

#### 2. The Pre-flight Validation Interceptor

Instead of trusting the LLM's raw JSON argument block, this node verifies the input locally:

```python
def validate_and_call_mcp(state: AgentState) -> dict:
    """Validates LLM tool call payloads before dispatching to MCP."""
    last_message = state["messages"][-1]
    
    if not isinstance(last_message, AIMessage) or not last_message.tool_calls:
        return {"messages": []}
    
    tool_call = last_message.tool_calls[0]
    tool_name = tool_call["name"]
    tool_args = tool_call["args"]
    
    # 🛡️ Pre-flight validation gate
    if tool_name == "query_customer":
        try:
            validated_args = QueryCustomerSchema(**tool_args)
            
            # Simulate remote MCP client execution (JSON-RPC 2.0)
            # In production: result = await mcp_client.call_tool(tool_name, validated_args.model_dump())
            mock_mcp_response = f"Customer records found for {validated_args.customer_id}. Status: Active."
            
            return {
                "messages": [ToolMessage(content=mock_mcp_response, tool_call_id=tool_call["id"])],
                "retry_count": 0,
                "last_tool_call": None
            }
        
        except ValidationError as e:
            # 💡 Intercept error locally and generate corrective steering
            error_msg = f"Validation Error in arguments for '{tool_name}': {e.errors()}"
            return {
                "messages": [ToolMessage(content=error_msg, tool_call_id=tool_call["id"])],
                "retry_count": state.get("retry_count", 0) + 1,
                "last_tool_call": tool_call
            }
    
    return {"messages": [ToolMessage(content="Unknown tool invocation.", tool_call_id=tool_call["id"])]}
```

#### 3. Orchestrating Graph Control Flow & Checkpoints

Now, compile the state graph with dynamic routing to handle retries and error correction:

```python
from langgraph.checkpoint.memory import MemorySaver

def route_after_tool(state: AgentState) -> Literal["agent", "human_review", END]:
    # Safeguard: prevent infinite hallucination/retry loops
    if state.get("retry_count", 0) >= 3:
        return "human_review"
    
    last_msg = state["messages"][-1]
    if isinstance(last_msg, ToolMessage) and "Validation Error" in last_msg.content:
        return "agent"  # Re-route to LLM for payload self-correction
    
    return END

def human_review_node(state: AgentState) -> dict:
    """Escalate repeatedly failing calls to a human-in-the-loop queue."""
    alert = AIMessage(content="[ESCALATION] Tool call failed validation 3 times. Pausing for human review.")
    return {"messages": [alert]}

# Construct the LangGraph workflow
builder = StateGraph(AgentState)

builder.add_node("validate_and_call_mcp", validate_and_call_mcp)
builder.add_node("human_review", human_review_node)

builder.add_edge(START, "validate_and_call_mcp")
builder.add_conditional_edges(
    "validate_and_call_mcp",
    route_after_tool,
    {
        "agent": START,
        "human_review": "human_review",
        END: END
    }
)
builder.add_edge("human_review", END)

# Attach state checkpointer for durable execution
checkpointer = MemorySaver()
resilient_mcp_graph = builder.compile(checkpointer=checkpointer)
```

---

### 📌 Production Key Takeaways

* **Never Pipe Raw RPC Errors:** An LLM treats raw JSON errors as prompt directives. Clean, human-readable error messages ensure the model can correct its arguments effectively.
* **Use State Persistence:** Always use a persistent checkpointer (like `PostgresSaver`) in production to make your agent resumable across pod restarts.
* **Enforce Hard Circuit Breakers:** Cap automated retries (`retry_count >= 3`) and route to a fallback or human review node to avoid unbounded inference costs.

---

### 💬 Over to You!

Are you running MCP servers in production yet? How do you handle schema mismatches and unexpected transport dropouts across your agents? Let's discuss your architectures in the comments below! 👇