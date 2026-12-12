---
title: Stop 429 Cascades: Scaling Async LLM Pipelines with Kafka & Python
published: true
tags: ai, python, dataengineering, architecture
---

At 2:14 AM on a Tuesday, our ingestion pipeline ingested 350,000 corporate contracts for vectorization and zero-shot entity extraction. Within 45 seconds, our Slack blew up with hundreds of HTTP 429 (Too Many Requests) alerts from our model provider.

What followed was a textbook cascading failure: workers retried aggressively with standard exponential backoff, locking up thread pools. Async tasks hung waiting for downstream HTTP sockets to clear, starving Kafka consumer heartbeats. The coordinator marked workers dead, triggered violent cluster-wide rebalance storms, dumped uncommitted offsets back onto surviving nodes, and multiplied the load. The pipeline didn't just stall—it melted.

If you are piping thousands of dynamic prompts per minute into commercial LLM endpoints (like OpenAI or Anthropic), naive loops will break your system. Here is how to build resilient, high-throughput LLM pipelines using **Kafka partition pausing** and **atomic multi-dimensional token buckets**.

---

### 🧠 Why Standard Rate Limiting Breaks for LLMs

Traditional REST consumers monitor a single dimension: **Requests Per Minute (RPM)**. If your quota is 10,000 RPM, you spin up a token bucket for ~166 requests/second.

With generative AI, this strategy crumbles due to three issues:

1. **Dual Constraints (RPM vs. TPM):** A prompt asking for a one-sentence summary costs 50 tokens; analyzing a 40-page PDF costs 30,000 tokens. An RPM-only limiter will easily blow past your **Tokens Per Minute (TPM)** quota.
2. **Heartbeat Starvation in Async Consumers:** If an async worker hits a 429 and runs `await asyncio.sleep(60)` inside its processing loop, the consumer may fail to poll before `max_poll_interval_ms` expires. Kafka assumes the worker crashed, revokes partitions, and starts a rebalance storm.
3. **Thundering Herds:** When an API says `Retry-After: 20`, having 200 distributed worker tasks wake up simultaneously at second 21 guarantees an instant secondary 429 cascade.

---

### 🛠️ Architecture: Reactive Backpressure via Consumer Pausing

Instead of putting async workers to sleep while hoarding in-flight Kafka records, we dynamically pause and resume partition consumption using native Kafka consumer controls:

```
 ┌──────────────────┐       1. Fetch Batch       ┌──────────────────────┐
 │   Apache Kafka   │ ─────────────────────────> │   aiokafka Consumer  │
 └──────────────────┘                            └──────────┬───────────┘
          ▲                                                 │
          │ 3. Pause/Resume Partitions                      │ 2. Check RPM + TPM
          │    (Heartbeats stay alive!)                     ▼
 ┌────────┴─────────┐                            ┌──────────────────────┐
 │ Consumer Loop    │ <───────────────────────── │ Redis Token Bucket   │
 └──────────────────┘                            └──────────────────────┘
```

When quotas near exhaustion, we call `consumer.pause(*partitions)`. The consumer continues invoking `.poll()` to maintain cluster heartbeats without pulling new records, completely preventing partition rebalance storms.

---

### ⚡ Step 1: Atomic Multi-Quota Token Bucket in Redis

We need an atomic check that verifies both estimated prompt tokens and request counts before dispatching an HTTP call. Here is an atomic Lua script executed in Redis:

```lua
-- KEYS[1]: Redis key for rate limiter
-- ARGV[1]: Requested tokens (TPM cost)
-- ARGV[2]: Max RPM capacity
-- ARGV[3]: Max TPM capacity
-- ARGV[4]: Current timestamp (seconds)

local key = KEYS[1]
local req_tokens = tonumber(ARGV[1])
local max_rpm = tonumber(ARGV[2])
local max_tpm = tonumber(ARGV[3])
local now = tonumber(ARGV[4])

local state = redis.call("HMGET", key, "curr_rpm", "curr_tpm", "last_reset")
local curr_rpm = tonumber(state[1]) or 0
local curr_tpm = tonumber(state[2]) or 0
local last_reset = tonumber(state[3]) or now

-- Reset every 60-second window
if now - last_reset >= 60 then
    curr_rpm = 0
    curr_tpm = 0
    last_reset = now
end

if (curr_rpm + 1 <= max_rpm) and (curr_tpm + req_tokens <= max_tpm) then
    redis.call("HMSET", key, "curr_rpm", curr_rpm + 1, "curr_tpm", curr_tpm + req_tokens, "last_reset", last_reset)
    redis.call("EXPIRE", key, 120)
    return 1 -- Allowed
else
    return 0 -- Throttled
end
```

---

### 🚀 Step 2: The Non-Blocking Consumer Loop

Below is the Python implementation using `aiokafka`. Notice how we pause partitions when capacity runs out, while still calling `getmany()` to preserve Kafka heartbeats.

```python
import asyncio
import time
import tiktoken
from aiokafka import AIOKafkaConsumer
import redis.asyncio as aioredis

enc = tiktoken.get_encoding("cl100k_base")
r = aioredis.from_url("redis://localhost:6379")

async def process_batch(consumer: AIOKafkaConsumer, check_quota_script):
    while True:
        # Fetch records from assigned partitions
        data = await consumer.getmany(timeout_ms=1000, max_records=20)
        
        if not data:
            await asyncio.sleep(0.1)
            continue

        for tp, messages in data.items():
            for msg in messages:
                prompt = msg.value.decode("utf-8")
                est_tokens = len(enc.encode(prompt)) + 500  # prompt + max completion
                
                # Atomic check against Redis
                allowed = await check_quota_script(
                    keys=["llm_quota:global"],
                    args=[est_tokens, 5000, 200000, int(time.time())]
                )
                
                if not allowed:
                    # 💡 Backpressure: Pause this partition to avoid fetching more
                    consumer.pause(tp)
                    print(f"⚠️ Quota saturated! Pausing partition {tp.partition}")
                    
                    # Schedule partition resumption in the background
                    asyncio.create_task(resume_after_delay(consumer, tp, delay=5.0))
                    break
                
                # Fire async LLM request
                asyncio.create_task(dispatch_inference(msg))

async def resume_after_delay(consumer, topic_partition, delay: float):
    await asyncio.sleep(delay)
    consumer.resume(topic_partition)
    print(f"⚡ Resumed partition {topic_partition.partition}")

async def dispatch_inference(msg):
    # Simulated LLM API call & offset commit
    await asyncio.sleep(0.3)
```

---

### 📌 Key Takeaways for Production Pipelines

* **Estimate Before Dispatch:** Count prompt tokens locally using `tiktoken` before sending requests. Don't wait for provider response headers to realize you overshot.
* **Never Block the Event Loop:** Avoid arbitrary `time.sleep()` or long un-polled `asyncio.sleep()` blocks inside message-fetching loops. Keep Kafka consumers pumping heartbeats.
* **Add Jitter to Resumption:** When unpausing partitions, apply randomized jitter (e.g., `delay = 5.0 + random.uniform(0.5, 2.0)`) to scatter worker retries.

---

### 💬 Let's Discuss!

How does your team handle provider rate limits when running batch LLM workloads? Have you wrestled with Kafka rebalances caused by long-running model inferences? Drop your experiences and edge cases in the comments below!