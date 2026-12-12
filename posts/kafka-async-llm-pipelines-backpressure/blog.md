# Scaling High-Throughput Async LLM Pipelines with Kafka and Adaptive Backpressure

🚨 At 2:14 AM on a Tuesday, our ingestion pipeline ingested 350,000 corporate contracts for vectorization and zero-shot entity extraction. Within 45 seconds, our Slack alerted with hundreds of HTTP 429 errors from our upstream LLM provider. 

What happened next was a textbook cascading failure: workers retried aggressively with standard exponential backoff, locking up thread pools. Async tasks hung waiting for downstream HTTP sockets to clear, starving Kafka consumer heartbeats. The coordinator marked consumers dead, triggered a violent cluster-wide rebalance, dumped the uncommitted offsets back onto healthy workers, and multiplied the load. The pipeline didn't just stall—it melted.

If you are piping tens of thousands of dynamic prompts per minute into commercial LLM endpoints (like OpenAI, Anthropic, or Azure), traditional thread pools and naive exponential backoffs will fail you. LLM rate limits are multidimensional—they enforce strict ceilings on both **Requests Per Minute (RPM)** and **Tokens Per Minute (TPM)**. 

To run these pipelines at maximum throughput without triggering provider bans or partition rebalance storms, you need **partition-aware backpressure** combined with **centralized dynamic token buckets**.

---

## 🧠 Why Standard Rate Limiting Breaks for LLMs

Standard API consumers usually enforce a single constraint: RPM. If your quota is 10,000 RPM, you deploy a leaky bucket or sliding window limiter at 166 requests/sec and call it a day.

With LLMs, that model falls apart for three reasons:

1. **Dual Constraints (RPM vs. TPM):** A prompt processing a 40-token query requires radically different capacity than a prompt processing a 30,000-token financial filing. An RPM-based limiter will easily blow past your TPM limit on large prompts.
2. **Heartbeat Starvation in Async Consumers:** If an async worker hits a 429 and runs `await asyncio.sleep(60)` inside its processing loop, the consumer may fail to invoke `.getmany()` or `.poll()` before `max_poll_interval_ms` expires. Kafka assumes the worker died, revokes its partitions, and triggers a rebalance.
3. **The Thundering Herd After Quota Resets:** When an HTTP 429 tells you to retry after 20 seconds, having 200 distributed workers sleep for exactly 20 seconds and then fire simultaneously guarantees a second 429.

To fix this, we decouple **rate limiting** from **message fetching** using native Kafka partition pause/resume primitives.

---

## 🛠️ Architecture: Reactive Backpressure via Consumer Pausing

Instead of putting workers to sleep while holding onto Kafka records, we implement an adaptive backpressure loop directly on the Kafka partition assignment.

```
                  ┌──────────────────────────────────────────────┐
                  │                 Apache Kafka                 │
                  │   [Topic: raw-documents-p0, p1, p2, p3]      │
                  └───────┬──────────────────────────────▲───────┘
                          │                              │
                Fetch     │ Pause/Resume                 │ Route DLQ
                Records   │ Partitions                   │ Failures
                          ▼                              │
                  ┌──────────────────────────────────────┴───────┐
                  │          aiokafka Consumer Loop              │
                  │  (Maintains heartbeats even when throttled)  │
                  └───────┬──────────────────────────────▲───────┘
                          │                              │
                          │ Check Quota                  │ Report
                          │ (RPM + TPM)                  │ Usage
                          ▼                              │
                  ┌──────────────────────────────────────┴───────┐
                  │        Redis Centralized Token Bucket        │
                  │   (Atomic Lua Scripts for Global RPM/TPM)    │
                  └───────┬──────────────────────────────▲───────┘
                          │                              │
                     Lease Approved                 Model Stream
                          ▼                              │
                  ┌──────────────────────────────────────┴───────┐
                  │       Async Worker Pool (OpenAI/Anthropic)   │
                  │        httpx / aiohttp non-blocking I/O      │
                  └──────────────────────────────────────────────┘
```

### The Ingestion Cycle

1. **Pre-flight Estimation:** Before dispatching an inference task, the consumer approximates the total token footprint: $\text{Tokens}_{\text{total}} = \text{Tokens}_{\text{prompt}} + \text{Tokens}_{\text{max\_completion}}$.
2. **Atomic Centralized Reservation:** A Lua script in Redis checks if both RPM and TPM buckets have sufficient capacity.
3. **Explicit Partition Pausing:** If capacity is exhausted, the consumer does **not** stop polling. Instead, it calls `consumer.pause(*consumer.assignment())`. This instructs Kafka to stop delivering new messages while the consumer continues to run background poll loops to maintain cluster heartbeats.
4. **Controlled Resume:** Once the token bucket window shifts and tokens replenish, the consumer executes `consumer.resume(*consumer.assignment())`, immediately re-engaging message ingestion.

---

## 💻 Implementation: aiokafka with Dynamic Redis Throttling

Here is a production-grade, asynchronous consumer using `aiokafka` and `redis.asyncio` that pauses ingestion when quotas are saturated.

```python
import asyncio
import logging
import time
from typing import Set
import redis.asyncio as aioredis
from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.errors import KafkaError

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("LLMPipeline")

# LUA script for atomic dual-token-bucket check (RPM and TPM)
TOKEN_BUCKET_LUA = """
local rpm_key = KEYS[1]
local tpm_key = KEYS[2]
local req_tokens = tonumber(ARGV[1])
local max_rpm = tonumber(ARGV[2])
local max_tpm = tonumber(ARGV[3])
local now = tonumber(ARGV[4])
local window = 60

-- Clear entries older than 60 seconds
redis.call('ZREMRANGEBYSCORE', rpm_key, '-inf', now - window)
redis.call('ZREMRANGEBYSCORE', tpm_key, '-inf', now - window)

local current_rpm = redis.call('ZCARD', rpm_key)
local tpm_entries = redis.call('ZRANGEBYSCORE', tpm_key, '-inf', '+inf')
local current_tpm = 0
for _, entry in ipairs(tpm_entries) do
    current_tpm = current_tpm + tonumber(entry)
end

if (current_rpm + 1 <= max_rpm) and (current_tpm + req_tokens <= max_tpm) then
    redis.call('ZADD', rpm_key, now, now .. ':' .. math.random())
    redis.call('ZADD', tpm_key, now, req_tokens .. ':' .. math.random())
    return 1
else
    return 0
end
"""

class LLMAdaptiveConsumer:
    def __init__(self, bootstrap_servers: str, group_id: str, topic: str, redis_url: str):
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self.topic = topic
        self.redis_url = redis_url
        self.consumer: AIOKafkaConsumer = None
        self.redis: aioredis.Redis = None
        self.paused_partitions: Set[TopicPartition] = set()

        # Quota Configuration: 5,000 RPM, 800,000 TPM
        self.max_rpm = 5000
        self.max_tpm = 800000

    async def initialize(self):
        self.redis = await aioredis.from_url(self.redis_url)
        self.consumer = AIOKafkaConsumer(
            self.topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=self.group_id,
            enable_auto_commit=False,
            max_poll_interval_ms=300000,  # 5 minutes
            session_timeout_ms=30000,     # 30 seconds
            auto_offset_reset="earliest"
        )
        await self.consumer.start()
        logger.info("⚡ Consumer and Redis state initialized successfully.")

    def estimate_tokens(self, text: str, max_gen_tokens: int = 500) -> int:
        # Heuristic estimation: ~4 chars per token for English text
        prompt_tokens = len(text) // 4
        return prompt_tokens + max_gen_tokens

    async def reserve_quota(self, estimated_tokens: int) -> bool:
        now = time.time()
        keys = ["quota:rpm", "quota:tpm"]
        args = [estimated_tokens, self.max_rpm, self.max_tpm, now]
        result = await self.redis.eval(TOKEN_BUCKET_LUA, 2, *keys, *args)
        return bool(result)

    async def process_llm_inference(self, payload: bytes):
        """Simulate async LLM API invocation."""
        await asyncio.sleep(0.4)  # Simulate network I/O
        # Real-world: invoke model via httpx/aiohttp, handle true usage returns

    async def run(self):
        await self.initialize()
        try:
            while True:
                # 1. Non-blocking retrieval of batched records
                records_by_partition = await self.consumer.getmany(
                    timeout_ms=1000, 
                    max_records=50
                )

                if not records_by_partition:
                    # If we paused partitions, check if quotas healed before resuming
                    if self.paused_partitions:
                        if await self.reserve_quota(100):
                            logger.info("🚀 Quota capacity restored. Resuming partitions.")
                            self.consumer.resume(*self.paused_partitions)
                            self.paused_partitions.clear()
                    continue

                for tp, records in records_by_partition.items():
                    for record in records:
                        estimated_tokens = self.estimate_tokens(record.value.decode("utf-8"))

                        # 2. Check distributed limits prior to dispatch
                        allowed = await self.reserve_quota(estimated_tokens)

                        if not allowed:
                            logger.warning(
                                f"⚠️ Quota reached. Pausing partition {tp.partition}. Initiating backpressure."
                            )
                            # Pause this partition so subsequent .getmany() calls skip it
                            self.consumer.pause(tp)
                            self.paused_partitions.add(tp)
                            
                            # Seek back to current record offset so it is re-fetched on resume
                            self.consumer.seek(tp, record.offset)
                            break  # Cease processing this partition's batch

                        # 3. Fire processing task asynchronously
                        asyncio.create_task(self.process_llm_inference(record.value))
                        await self.consumer.commit({tp: record.offset + 1})

        except KafkaError as exc:
            logger.error(f"Kafka exception encountered: {exc}", exc_info=True)
        finally:
            await self.consumer.stop()
            await self.redis.close()

if __name__ == "__main__":
    runner = LLMAdaptiveConsumer(
        bootstrap_servers="localhost:9092",
        group_id="llm-document-extractors",
        topic="document-jobs",
        redis_url="redis://localhost:6379/0"
    )
    asyncio.run(runner.run())
```

---

## ⚠️ Production Pitfalls & Hard-Won Lessons

### 1. The Offset Seek Trap
When pausing a partition inside a batch, you must manually reset your offset using `consumer.seek(tp, record.offset)`. If you consume record offset `100` through `150`, hit a rate limit on `120`, and pause partition execution without seeking back, Kafka's in-memory iterator will continue at `151` on the next poll cycle after resumption. This causes silent record drops.

### 2. High-Frequency Redis Contention
Sliding-window algorithms that use Redis Sorted Sets (`ZADD`, `ZRANGEBYSCORE`) create significant lock contention if hundreds of workers run them concurrently. At high scale (50,000+ RPM), swap out sliding-log sets for fixed 1-second interval bucket counters using Redis hashes (`HINCRBY`) with time-bucket rotation. It trades precision for low CPU overhead.

### 3. Dynamic Prompt Sizing & Token Margins
Prompt estimation heuristics (like `len(prompt) // 4`) will occasionally undercount, particularly for code or multimodality (inline images, tables). Always factor in a **15% token safety overhead** on pre-flight checks:

$$\text{Tokens}_{\text{reserved}} = \lceil (\text{Tokens}_{\text{estimated}} \times 1.15) \rceil$$

When the inference provider returns actual token usage in the completion payload (e.g., `usage.total_tokens`), reconcile the difference asynchronously in your Redis tracker.

### 4. Handling HTTP 429 Responses
Even with token buckets, providers may reduce limits unexpectedly due to infrastructure outages. When you catch a 429 response:
1. Parse the `Retry-After` header.
2. Immediately pause all assigned partitions on that consumer instance.
3. Push the active payload to an intermediate retry queue with exponential jitter.
4. Route jobs that fail more than three times to an S3-backed Dead Letter Queue (DLQ) to protect the main stream from poison-pill inputs.

---

## 📌 Key Takeaways

* **Interception Over Retries:** Control rate limits *before* calling the model provider by pairing pre-flight token estimation with distributed Redis token buckets.
* **Pause, Don't Sleep:** Never call `asyncio.sleep()` inside an active Kafka polling loop. Use `consumer.pause()` and `consumer.resume()` on partition objects to preserve heartbeats and eliminate partition rebalances.
* **Manage Dual Constraints:** Track Requests Per Minute (RPM) and Tokens Per Minute (TPM) concurrently. Rate limits for LLMs are almost always multi-variable.
* **Keep Polling During Backpressure:** Calling `consumer.getmany()` or `.poll()` on paused partitions returns empty batches while keeping your consumer group healthy and responsive to broker coordinators.
