---
title: Stop Agent Memory Loss: Building a Hybrid Vector and Graph Store in Python
published: true
tags: ai, python, architecture, machinelearning
---

🚨 At 3:14 AM on a Tuesday, our autonomous database migration agent executed a catastrophic `DROP TABLE orders_archive_v1`.

The agent hadn't hallucinated the SQL syntax. Instead, it was on turn 68 of a complex migration lifecycle. Sixty turns earlier, the orchestrator had generated a critical causal constraint:

> *"Retain `orders_archive_v1` until reconciliation batch `B-9021` marks `migration_status = COMPLETE`."*

Under standard sliding-window context compaction, that initial directive had long since fallen off the token cliff. When the agent queried its semantic vector store with *"Current status of archive tables,"* the top-$k$ nearest neighbors surfaced irrelevant schema definitions and past drop commands from prior successful steps. 

The temporal link between batch `B-9021` and the retention policy had vanished into thin air.

---

### 🧠 Why Flat Vector Memory Fails in Production

Most agent frameworks default to flat context management: appending messages to a list until hitting a token limit, then either truncating the transcript or passing it to an LLM summarizer.

When we rely solely on dense vector retrieval to rescue agents from context limits, three distinct failure modes emerge:

1. **Topological Blindness**: Dense embeddings compress text into a fixed-dimensional space where semantic distance does not reflect logical sequence. *"Deploy service X after service Y"* and *"Deploy service Y after service X"* occupy nearly identical vector neighborhoods despite having opposite causal requirements.
2. **Entity Drift Across State Mutations**: If an agent assigns `target_env = staging` at $t_1$ and updates it to `target_env = production` at $t_{14}$, vector retrieval for *"current target environment"* frequently returns both entries with comparable cosine similarities.
3. **Loss of Multi-Hop Provenance**: Root-cause analysis requires traversing chains of execution: Tool A yielded Output B, which triggered Decision C, mutating State D. Vector search can find D, but cannot reliably traverse backward to audit Tool A.

```
+-------------------------------------------------------------+
|                      AGENT WORKING STATE                    |
|                (Short-Term Scratchpad Context)              |
+------------------------------+------------------------------+
                               |
                Flush / Hydrate via Checkpoint
                               |
         +---------------------+---------------------+
         |                                           |
         v                                           v
+-----------------------+                 +-----------------------+
|      GRAPH STORE      |                 |     VECTOR STORE      |
|    (Neo4j / NetworkX) |                 |   (Qdrant / pgvector) |
+-----------------------+                 +-----------------------+
| - Causal Relationships|                 | - Unstructured Logs   |
| - Temporal State DAGs |                 | - Semantic Similarity |
| - Entity Dependencies |                 | - Fuzzy Goal Matching |
+-----------------------+                 +-----------------------+
         |                                           |
         +---------------------+---------------------+
                               |
                  Reciprocal Rank Fusion (RRF)
                               v
                     Hydrated Context Window
```

To build agents that persist reliably across days, weeks, and thousands of tool executions, we need a two-tier memory architecture: an **Episodic Knowledge Graph (KG)** paired with a **High-Dimensional Vector Index**.

---

### 🛠️ Modeling Temporal Causality with Cypher

Vector databases cannot natively traverse relationships like `DEPENDS_ON`, `MUTATED_BY`, or `PRECEDED_BY`. By persisting agent events into a graph store (such as Neo4j), we can model causal dependencies explicitly.

Here is how we model migration constraints in Cypher:

```cypher
// Create the table entity and the migration batch
CREATE (t:DatabaseEntity {name: 'orders_archive_v1', type: 'table'})
CREATE (b:ReconciliationBatch {id: 'B-9021', status: 'IN_PROGRESS'})

// Create the causal constraint
CREATE (d:Directive {id: 'dir_402', action: 'DROP', target: 'orders_archive_v1'})
CREATE (d)-[:REQUIRES_CONDITION]->(c:Condition {
    field: 'migration_status',
    expected_value: 'COMPLETE'
})
CREATE (c)-[:EVALUATED_AGAINST]->(b)
```

Before executing any irreversible action, the agent queries the graph for unresolved dependencies rather than relying on LLM intuition:

```cypher
// Check if any prerequisites remain incomplete
MATCH (d:Directive {action: 'DROP', target: 'orders_archive_v1'})
      -[:REQUIRES_CONDITION]->(c:Condition)
      -[:EVALUATED_AGAINST]->(batch)
WHERE batch.status <> c.expected_value
RETURN count(c) AS blocking_conditions
```

If `blocking_conditions > 0`, the tool execution aborts immediately—eliminating the hallucination risk.

---

### ⚡ Implementing Hybrid Retrieval with Reciprocal Rank Fusion (RRF)

Pure graph lookups are rigid, while pure vector searches are imprecise. The sweet spot is combining both using **Reciprocal Rank Fusion (RRF)**.

Here is a lightweight Python implementation showing how to fuse results from both memory layers:

```python
from collections import defaultdict
from typing import Dict, List

def reciprocal_rank_fusion(
    vector_results: List[str],
    graph_results: List[str],
    k: int = 60
) -> Dict[str, float]:
    """
    Combines ranked lists from vector search and graph traversals
    using Reciprocal Rank Fusion.
    """
    rrf_scores: Dict[str, float] = defaultdict(float)
    
    # Score vector rankings
    for rank, doc_id in enumerate(vector_results):
        rrf_scores[doc_id] += 1.0 / (k + (rank + 1))
        
    # Score graph causal rankings
    for rank, doc_id in enumerate(graph_results):
        rrf_scores[doc_id] += 1.0 / (k + (rank + 1))
        
    # Sort by descending RRF score
    return dict(sorted(rrf_scores.items(), key=lambda item: item[1], reverse=True))

# Example Usage
vector_hits = ["table_schema_v1", "directive_dir_402", "backup_policy_2024"]
graph_hits = ["directive_dir_402", "batch_B-9021_status", "table_schema_v1"]

hybrid_context = reciprocal_rank_fusion(vector_hits, graph_hits)
for item_id, score in hybrid_context.items():
    print(f"{item_id}: {score:.4f}")
```

Output:
```text
directive_dir_402: 0.0325
table_schema_v1: 0.0323
batch_B-9021_status: 0.0161
backup_policy_2024: 0.0161
```

Notice how `directive_dir_402` moves straight to the top of the context prompt because it was surfaced by both semantic relevance and causal graph traversal.

---

### 📌 Practical Rules for Production Hybrid Memory

1. **Write Asynchronously to the Graph**: Do not block immediate agent actions with complex graph queries. Push state transitions to an asynchronous background worker (Celery, temporal, or BullMQ) to update your graph nodes.
2. **Isolate Hard Invariants from Semantic Search**: Irreversible commands (`DROP`, `DELETE`, `TERMINATE_INSTANCE`) should **always** execute deterministic graph validation checks before calling tool functions.
3. **Prune Stale Working State, Keep Provenance**: You do not need to keep 100 turns of raw tokens in memory. Flush intermediate step artifacts into vector embeddings, and preserve their parent-child links in your graph.

---

### 🚀 Wrapping Up

Vector databases give agents an intuitive semantic memory, but graphs give them a grounded sense of time, state, and causality. If your agent is failing across multi-step execution workflows, stop tweaking prompt templates—give it an explicit graph spine.

💡 **How are you currently handling long-running state and causal checks in your agents? Are you purely relying on context compaction, or have you experimented with graph databases? Let's discuss in the comments below!**