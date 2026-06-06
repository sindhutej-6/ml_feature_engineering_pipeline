# Pipeline Analysis

## Batch vs. Streaming Divergence

When comparing feature values computed by our real-time PyFlink streaming pipeline against a traditional batch computation (e.g., using Pandas or Spark on a static dataset of the generated events), several key divergences occur:

1. **Windowing Semantics and Boundaries:**
   - In batch processing, if we group events by hour (e.g., `GROUP BY HOUR(timestamp)`), the boundaries are fixed and absolute.
   - In streaming with event-time processing, Flink closes a window only when the watermark passes the end of the window. A batch job processes the entire dataset instantly and yields the exact same aggregates. In streaming, a window might emit early or partial results if configured with early triggers, although in this pipeline we only emit on window close. Divergences can occur if the batch job uses processing time or different alignment for sliding windows compared to Flink's precise epoch-aligned windows.

2. **Late Data Handling:**
   - A batch job sees all data simultaneously. If an event is timestamped `10:05` but arrives out of order in the file at the very end, the batch job still groups it correctly into the `10:00 - 11:00` bucket.
   - The streaming pipeline drops late events that arrive after the watermark has passed the window end (i.e., events delayed by more than the 30-second bounded out-of-orderness tolerance). Consequently, the streaming pipeline's aggregations (e.g., `click_rate` or `engagement_rate`) might be slightly lower or different than the batch pipeline if late events were dropped.

3. **Ordering Differences:**
   - In stream-table joins (e.g., `category_affinity_score`), Flink joins the `user-events` stream with the current state of the `content-metadata` changelog table. If a metadata update arrives late, earlier user events might be joined with older or missing metadata. A batch job typically joins against the final, complete metadata table, ensuring 100% enrichment. 

**Implications for ML Models:** 
Models trained on batch data but served with streaming features may suffer from "feature skew." The model expects complete, perfectly ordered data, but real-time features might be slightly incomplete due to dropped late events or slightly delayed metadata joins. It is crucial to use the streaming changelog (e.g., the `feature-store` topic) to generate point-in-time correct training data, ensuring the model trains on the exact features it will see in production.

## Late Event Handling

The pipeline implements late event handling via Flink's `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(30))`. 

**Mechanism:**
- Flink extracts the event-time timestamp from the `timestamp` field of the `user-events` JSON payload.
- The watermark progresses as the maximum observed timestamp minus the 30-second tolerance. For example, if the latest event seen has a timestamp of `10:01:30`, the watermark advances to `10:01:00`.
- The data producer is intentionally configured to simulate network delays by generating 5% of events with timestamps between 35 and 90 seconds in the past relative to the simulated current time.

**Observed Behavior:**
- Because our watermark tolerance is exactly 30 seconds, the deliberately delayed events (35-90 seconds late) arrive with a timestamp that is *older* than the current watermark. 
- When Flink's window operator receives these events, it evaluates them against the window lifecycle. Since the watermark has already passed the end of the window to which these events belong, Flink drops them.
- This behavior is evidenced by the "Late Events Dropped" metric visible on the Observability Dashboard. As the simulation runs, this counter steadily increments, correlating directly with the 5% late events injected by the producer. 
- If an event was delayed by only 20 seconds, it would arrive before the watermark advanced past its timestamp, and Flink would successfully incorporate it into the correct window aggregation, buffering it in state until the window fires. 

This strict handling ensures that our feature values are emitted deterministically and without unbounded latency, which is essential for low-latency ML inference.
