---
'@mastra/valkey-streams': patch
---

Fixed stream consumer-group `nack` redeliveries retrying capped events (such as `workflow.step.run`) with zero delay, which could exhaust all workflow delivery attempts during a brief API rollout blip. Capped stream redeliveries now apply the same jittered exponential backoff (`50 ms` up to `1,000 ms`) used for uncapped terminal events, and wake pending backoff timers immediately on `unsubscribe()` or `close()`.
