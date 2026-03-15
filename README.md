# clanker-scheduler

Cron-like scheduling engine on tokio.

Define schedules (one-shot, interval, or cron patterns), add them to an
engine, and tick to check which ones have fired. Schedules carry an arbitrary
JSON payload that the consumer interprets — the engine just handles timing.

## Schedule kinds

- **Once** — fires at a specific datetime
- **Interval** — fires every N seconds/minutes/hours
- **Cron** — fires on minute/hour/day-of-week patterns

## Usage

```rust
use clanker_scheduler::{ScheduleEngine, Schedule, ScheduleKind};
use std::time::Duration;

let engine = ScheduleEngine::new();

// Fire every 30 seconds
let id = engine.add(Schedule::new(
    "health-check",
    ScheduleKind::interval(Duration::from_secs(30)),
    serde_json::json!({"action": "ping"}),
));

// Check what's due
let events = engine.tick();
```

## License

MIT
