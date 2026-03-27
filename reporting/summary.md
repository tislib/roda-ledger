## Test Summary

| Scenario | Duration | TPS | Mean | p99 | p999 | Notes |
|----------|----------|-----|------|-----|------|-------|
| **Spike** | 21s | 1.4M | 125ns | 300ns | 420ns | Handles massive transaction bursts without queue build-up. |
| **Spike Recovery** | 121s | 808K | 121ns | 310ns | 430ns | Rapid recovery and queue drainage after a load spike. |
| **Peak Load** | 121s | 1.5M | 422ns | 210ns | 170µs | Maintains high capacity during sustained peak loads. |
| **Load Ramp** | 121s | 489K | 72ns | 200ns | 330ns | Linear scaling with predictable latency as volume increases. |
| **Mixed Workload** | 601s | 2.3M | 614ns | 350ns | 91µs | Optimal handling of diverse transaction types. |
| **Account Scale** | 600s | 637K | 1.41µs | 540ns | 404µs | Maintains performance as the total number of accounts grows. |
