# Architecting Hierarchical Agent Memory with Hybrid Vector and Graph Stores

🚨 At 3:14 AM on a Tuesday, our autonomous database migration agent executed a catastrophic `DROP TABLE orders_archive_v1`. 

The agent hadn't hallucinated the SQL syntax. Instead, it was on turn 68 of a complex migration lifecycle. Sixty turns earlier, the orchestrator had generated a critical causal constraint: *"Retain `orders_archive_v1` until reconciliation batch `B-9021` marks `migration_status = COMPLETE`."* 

Under standard sliding-window context compaction, that initial directive had long since fallen off the token cliff. When the agent queried its semantic vector store with *"Current status of archive tables,"* the top-$k$ nearest neighbors surfaced irrelevant schema definitions and past drop commands from prior successful steps. The temporal link between batch `B-9021` and the retention policy had vanished.

Semantic vector search excels at topical relevance, but it is fundamentally blind to sequence, state mutations, and causal chains. To run autonomous agents that persist across days, weeks, and thousands of tool executions, you need a dual-tier hierarchical memory architecture: an episodic, temporal Knowledge Graph (KG) paired with a high-dimensional vector index.

---

## 🧠 The Failure Modes of Flat Agent Memory

Most agent frameworks default to flat context management: appending messages to a list until hitting a token threshold, then either truncating the head or passing the transcript through a summarizer. 

This approach breaks down in production due to three architectural flaws:

1. **Topological Blindness**: Dense embeddings compress text into a fixed-dimensional space where semantic distance does not reflect logical state. "Deploy service X after service Y" and "Deploy service Y after service X" occupy nearly identical vector neighborhoods despite having opposite causal requirements.
2. **Entity Drift across State Mutations**: If an agent assigns a variable `target_env = staging` at $t_1$ and updates it to `target_env = production` at $t_{14}$, vector retrieval for *"current target environment"* often returns both entries with comparable cosine similarities.
3. **Loss of Multi-Hop Episodic Provenance**: Complex root-cause analysis requires traversing chains of execution: Tool A yielded Output B, which triggered Decision C, which mutated State D. Vector search can find D, but cannot reliably traverse backward to uncover Tool A.

```
+-------------------------------------------------------------+
|                      AGENT WORKING STATE                    |
|                (Short-Term Scratchpad Context)              |
+------------------------------+------------------------------+
                               |
               Flush / Hydrate via Checkpointer
                               |
         +---------------------+---------------------+
         |                                           |
         v                                           v
+-----------------------+                 +-----------------------+
|     GRAPH STORE       |                 |     VECTOR STORE      |
|       (Neo4j)         |                 |       (Qdrant)        |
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
                     Hydrated Working Context
```

To solve this, we split memory into two distinct tiers:
* **Working Context (Short-Term)**: Fast, volatile, in-memory state tracking the immediate task scratchpad.
* **Episodic & Declarative Persistence (Long-Term)**: A hybrid substrate using **Neo4j** for temporal and relational causality, alongside **Qdrant** for high-recall semantic discovery.

---

## 🛠️ Implementing a Hybrid LangGraph Checkpointer

Let's build a unified memory saver for LangGraph that intercepts state updates, stores dense embeddings in Qdrant, updates temporal nodes and edges in Neo4j, and executes parallel hybrid retrieval using Reciprocal Rank Fusion (RRF).

### Prerequisites

```bash
pip install langgraph langchain-openai neo4j qdrant-client
```

### The Hybrid Store Implementation

```python
import asyncio
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
from neo4j import AsyncGraphDatabase
from qdrant_client import AsyncQdrantClient
from qdrant_client.http import models as qmodels
from langchain_openai import OpenAIEmbeddings

class HybridAgentMemory:
    def __init__(
        self,
        neo4j_uri: str,
        neo4j_auth: Tuple[str, str],
        qdrant_url: str,
        collection_name: str = "agent_episodes",
    ):
        self.neo4j_driver = AsyncGraphDatabase.driver(neo4j_uri, auth=neo4j_auth)
        self.qdrant_client = AsyncQdrantClient(url=qdrant_url)
        self.collection_name = collection_name
        self.embeddings = OpenAIEmbeddings(model="text-embedding-3-small")

    async def record_event(
        self,
        session_id: str,
        event_id: str,
        content: str,
        actor: str,
        parent_event_id: Optional[str] = None,
        entities: Optional[List[Dict[str, str]]] = None,
    ):
        """Persist state mutations to both Graph and Vector stores concurrently."""
        timestamp = datetime.now(timezone.utc).isoformat()
        vector = await self.embeddings.aembed_query(content)

        # 1. Prepare Qdrant Vector Upsert
        point = qmodels.PointStruct(
            id=event_id,
            vector=vector,
            payload={
                "session_id": session_id,
                "content": content,
                "actor": actor,
                "timestamp": timestamp,
            },
        )
        qdrant_task = self.qdrant_client.upsert(
            collection_name=self.collection_name, points=[point]
        )

        # 2. Prepare Neo4j Graph Mutation
        cypher = """
        MERGE (s:Session {id: $session_id})
        CREATE (e:Event {
            id: $event_id,
            content: $content,
            actor: $actor,
            timestamp: datetime($timestamp)
        })
        MERGE (s)-[:HAS_EVENT]->(e)
        WITH e
        FOREACH (_ IN CASE WHEN $parent_id IS NOT NULL THEN [1] ELSE [] END |
            MERGE (p:Event {id: $parent_id})
            CREATE (p)-[:PRECEDED {created_at: datetime($timestamp)}]->(e)
        )
        WITH e
        UNWIND $entities AS ent
            MERGE (entity:Entity {name: ent.name})
            ON CREATE SET entity.type = ent.type
            CREATE (e)-[:MUTATED {action: ent.action}]->(entity)
        """
        neo4j_task = self.neo4j_driver.execute_query(
            cypher,
            session_id=session_id,
            event_id=event_id,
            content=content,
            actor=actor,
            timestamp=timestamp,
            parent_id=parent_event_id,
            entities=entities or [],
        )

        # Execute persistence concurrently
        await asyncio.gather(qdrant_task, neo4j_task)

    async def hybrid_recall(
        self,
        session_id: str,
        query: str,
        limit: int = 5,
        rrf_k: int = 60,
    ) -> List[Dict[str, Any]]:
        """Query vector store and graph causal chains in parallel, merge via RRF."""
        query_vector = await self.embeddings.aembed_query(query)

        # Task A: Vector Search (Semantic Proximity)
        vector_task = self.qdrant_client.search(
            collection_name=self.collection_name,
            query_vector=query_vector,
            query_filter=qmodels.Filter(
                must=[
                    qmodels.FieldCondition(
                        key="session_id",
                        match=qmodels.MatchValue(value=session_id),
                    )
                ]
            ),
            limit=limit * 2,
        )

        # Task B: Graph Search (Recent Causal Chain & Unresolved Dependencies)
        cypher = """
        MATCH (s:Session {id: $session_id})-[:HAS_EVENT]->(e:Event)
        OPTIONAL MATCH (e)-[r:MUTATED]->(ent:Entity)
        OPTIONAL MATCH (p:Event)-[:PRECEDED]->(e)
        RETURN e.id AS event_id, e.content AS content, e.timestamp AS ts,
               p.id AS parent_id, collect(ent.name) AS affected_entities
        ORDER BY e.timestamp DESC
        LIMIT $limit
        """
        graph_task = self.neo4j_driver.execute_query(
            cypher, session_id=session_id, limit=limit * 2
        )

        vector_results, graph_records = await asyncio.gather(vector_task, graph_task)

        # Rank aggregation using Reciprocal Rank Fusion (RRF)
        scores: Dict[str, float] = {}
        content_map: Dict[str, Dict[str, Any]] = {}

        for rank, hit in enumerate(vector_results):
            eid = str(hit.id)
            scores[eid] = scores.get(eid, 0.0) + (1.0 / (rrf_k + rank + 1))
            content_map[eid] = {
                "event_id": eid,
                "content": hit.payload["content"],
                "source": "vector",
            }

        for rank, record in enumerate(graph_records[0]):
            eid = record["event_id"]
            scores[eid] = scores.get(eid, 0.0) + (1.0 / (rrf_k + rank + 1))
            if eid not in content_map:
                content_map[eid] = {
                    "event_id": eid,
                    "content": record["content"],
                    "source": "graph",
                    "affected_entities": record["affected_entities"],
                }

        # Sort by unified RRF score
        sorted_events = sorted(scores.keys(), key=lambda k: scores[k], reverse=True)
        return [content_map[eid] for eid in sorted_events[:limit]]
```

---

## ⚡ Handling Dynamic State: The Recency-Weighted Decay

In long-running autonomous workflows, absolute recall leads to memory pollution. Without active pruning or ranking decay, an assertion made 400 turns ago can inappropriately outrank a fresh state mutation.

We apply a temporal decay function directly within the ranking phase. The score for any retrieved node $i$ is penalized by its temporal distance from current time $t$:

$$S(i, t) = S_{base}(i) \cdot e^{-\lambda (t - t_i)}$$

Where:
* $S_{base}(i)$ is the Reciprocal Rank Fusion score from the hybrid search.
* $\lambda$ is the decay constant calibrated to the volatility of the task domain.
* $(t - t_i)$ is elapsed time (measured in hours or sequence steps).

```python
import math

def apply_temporal_decay(
    base_score: float, 
    event_timestamp: datetime, 
    half_life_hours: float = 12.0
) -> float:
    now = datetime.now(timezone.utc)
    delta_hours = max(0.0, (now - event_timestamp).total_seconds() / 3600.0)
    
    # Lambda derivation from half-life: lambda = ln(2) / half_life
    decay_lambda = math.log(2) / half_life_hours
    return base_score * math.exp(-decay_lambda * delta_hours)
```

For graph state, decay isn't just a score penalty—it's a trigger for **automated graph compaction**. When intermediate event chains exceed a depth threshold, an asynchronous task summarizes sequences of `(:Event)-[:PRECEDED]->(:Event)` into a single synthetic checkpoint node, preserving the boundary inputs and final state outputs while collapsing the intermediate noise.

---

## ⚠️ Common Production Pitfalls

### 1. Neo4j Index Omission on Transaction Identifiers
Failing to establish composite indices on temporal metadata guarantees catastrophic Cypher performance degradation as the session grows beyond $10^4$ nodes.

```cypher
CREATE CONSTRAINT unique_event_id IF NOT EXISTS
FOR (e:Event) REQUIRE e.id IS UNIQUE;

CREATE INDEX event_session_timestamp IF NOT EXISTS
FOR (e:Event) ON (e.timestamp);
```

### 2. Dual-Write Inconsistency
When writing to both Qdrant and Neo4j, network partitions will eventually cause one to fail while the other succeeds. 
* **The Fix**: Wrap writes in an outbox pattern or mark points in Qdrant with an unconfirmed status until the Neo4j transaction commits. If strict consistency is overkill, build a background reconciler that periodically synchronizes graph nodes with vector IDs.

### 3. Vector-Only Context Injection
Never pass raw, unstructured search results directly into the prompt without graph context. Always serialize the causal graph path:

```
[Context History]
- Event: Ran Schema Migration (ID: evt_102)
  └─ Caused: Mutated Entity [orders_v2: CREATED]
- Dependency Warning:
  └─ Entity [orders_archive_v1] LOCKED BY Task [batch_B9021: IN_PROGRESS]
```

This simple formatting change grounds the LLM in the system's causal realities, preventing catastrophic actions on downstream dependencies.

---

## 📌 Key Takeaways

* **Decouple Memory Tiers**: Split agent state into volatile working context (short-term scratchpad) and a hybrid persistence engine for episodic history.
* **Model Causality Explicitly**: Vector search cannot reliably discern sequence or dependency. Use a property graph to track entity mutations, predecessors, and prerequisite states.
* **Retrieve Concurrently via RRF**: Query graph paths and dense vectors in parallel, combining their outputs with Reciprocal Rank Fusion to balance semantic relevance with logical continuity.
* **Tame Memory Bloat**: Prevent memory bloat and stale context by applying exponential time-decay scoring and asynchronously collapsing intermediate graph nodes into summarized checkpoints.
