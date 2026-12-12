---
title: Building Resilient Event-Driven LLM Systems with Kafka and Redis
published: true
tags: python, ai, architecture, redis
---

🚨 It was 2:15 AM on a Tuesday when our production cluster melted down.

A batch import job dropped 42,000 documents into our pipeline—each requiring entity extraction, classification, and summarization via an upstream LLM provider.

Within ninety seconds, synchronous HTTP worker threads hit connection pool exhaustion while waiting on 10-second model generations. Downstream rate limits (`HTTP 429`) triggered aggressive exponential backoff logic across dozens of microservice pods. The resulting thundering herd took down our API gateways. Worse still, because thousands of these records were near-identical boilerplate documents, we burned thousands of dollars in token costs processing duplicates.

Treating LLMs like standard sub-millisecond microservices is a recipe for downtime. Large language models are high-latency, nondeterministic, cost-variable external dependencies. 

Let’s walk through how to build a production-grade, event-driven architecture using **Apache Kafka**, **RedisVL semantic caching**, and **dual-phase Pydantic guardrails**.

---

### ⚡ The Fragility of Synchronous LLM Calls

Synchronous request-reply cycles fail hard under LLM-specific operational realities:

* 📌 **P99 Tail Latency Spikes:** Generation times fluctuate wildly depending on input token count, provider cluster load, and output lengths (ranging from 800ms to 25+ seconds).
* 📌 **Runaway Token Costs:** Traditional exact-string hashing fails if whitespace or minor wording changes, triggering expensive inferences for essentially identical prompts.
* 📌 **Schema Drift and Hallucinations:** Even with strict prompt engineering, LLMs will eventually emit malformed JSON or violate payload constraints.

Here is how we decouple this workflow into an asynchronous event stream:

```text
Client ──> Kafka Topic ──> Async Consumer ──> RedisVL Semantic Cache
                                                  │
                       ┌──────────────────────────┴──────────────────────────┐
                 [Cache Hit]                                           [Cache Miss]
                       │                                                     │
                       ▼                                                     ▼
               Sub-15ms Return                                           LLM Call
                                                                             │
                                                                             ▼
                                                                 Dual-Phase Validation
                                                                  ├── Pass ──> Egress Topic
                                                                  └── Fail ──> DLQ Topic
```

---

### 🛠️ Step 1: Semantic Caching with RedisVL

Exact string caches miss slight prompt variations like *"Summarize this report"* versus *"Give me a brief summary of this document."*

Using vector-based semantic caching, we convert prompts into embeddings and calculate cosine distance. If the distance is below a strict threshold (e.g., `<= 0.10`), we return the cached JSON directly.

Here is a clean implementation using `redisvl` and `langchain` embeddings:

```python
from redisvl.extensions.llmcache import SemanticCache
from langchain_openai import OpenAIEmbeddings
import os

# Initialize vector-backed semantic cache
embeddings = OpenAIEmbeddings(model="text-embedding-3-small")
llm_cache = SemanticCache(
    redis_url=os.getenv("REDIS_URL", "redis://localhost:6379"),
    threshold=0.10,  # Strict distance threshold for high accuracy
    ttl=86400        # 24-hour cache retention
)

def get_cached_or_generate(prompt: str) -> tuple[str, bool]:
    # Check semantic cache for near-duplicate prompts
    cached_response = llm_cache.check(prompt=prompt)
    if cached_response:
        return cached_response[0]["response"], True
    
    return None, False
```

---

### 🛠️ Step 2: Robust Schema Guardrails with Pydantic

Never push raw LLM output directly into downstream systems. Use dual-phase validation: enforce JSON mode at the API layer, and pass completions through a strict Pydantic model with custom field validators before acknowledging consumption.

```python
from pydantic import BaseModel, Field, field_validator
from typing import List
import json

class ExtractedEntity(BaseModel):
    name: str
    category: str
    confidence: float = Field(ge=0.0, le=1.0)

class PipelineOutput(BaseModel):
    summary: str
    entities: List[ExtractedEntity]

    @field_validator("summary")
    @classmethod
    def validate_summary_length(cls, v: str) -> str:
        if len(v.strip()) < 20:
            raise ValueError("Generated summary is too short or empty.")
        return v

def parse_and_validate(raw_llm_json: str) -> PipelineOutput:
    parsed_dict = json.loads(raw_llm_json)
    return PipelineOutput(**parsed_dict)
```

---

### 🚀 Step 3: Bringing It Together with Kafka & DLQ Routing

By consuming messages asynchronously from a Kafka topic, we throttle worker concurrency cleanly. When an LLM fails or produces unparseable data, the worker sends the raw payload to a Dead-Letter Queue (DLQ) topic instead of crashing the process.

```python
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
import asyncio
import json

async def process_event(msg, producer: AIOKafkaProducer):
    payload = json.loads(msg.value.decode("utf-8"))
    prompt = payload.get("prompt")
    
    # 1. Check Semantic Cache
    cached, is_hit = get_cached_or_generate(prompt)
    if is_hit:
        await producer.send_and_wait("llm.completions", cached.encode("utf-8"))
        return

    # 2. Invoke LLM and Validate
    try:
        # Hypothetical LLM client call
        raw_response = await fake_llm_call(prompt)
        validated = parse_and_validate(raw_response)
        
        # Store successful output in semantic cache
        llm_cache.store(prompt=prompt, response=validated.model_dump_json())
        
        # Emit success event
        await producer.send_and_wait("llm.completions", validated.model_dump_json().encode("utf-8"))
    except Exception as exc:
        # Route malformed schemas or API timeouts to DLQ for inspection
        dlq_payload = {"raw_prompt": prompt, "error": str(exc)}
        await producer.send_and_wait("llm.dlq", json.dumps(dlq_payload).encode("utf-8"))
```

---

### 💡 Key Takeaways

1. **Decouple Ingestion:** Ingest via Kafka or RabbitMQ. Never let external users sit on a synchronous HTTP connection waiting for inference.
2. **Cache Semantically:** Using tools like RedisVL allows you to absorb 30–60% of repetitive batch queries with sub-millisecond lookups.
3. **Fail Safely with DLQs:** Schema violations will happen. Route failed inputs to a DLQ so your pipeline stays green while you debug edge cases.

How are you managing LLM rate limits and nondeterministic schemas in your stack? Have you experimented with semantic caching yet? Let's discuss in the comments below! 👇