# Architecture - team roku-nana

Use case: follow the sales of an online shop in real time.

```mermaid
flowchart TD
    SIM["Simulator<br/>about 20 events per second"] --> KAFKA["Kafka<br/>topic clicks"]
    KAFKA -->|"Spark streaming: bronze.py"| BRONZE[("Bronze - Delta<br/>raw messages, nothing removed")]
    BRONZE -->|"Spark streaming: silver.py"| SILVER[("Silver - Delta<br/>valid events, one row per event_id")]
    SILVER -.-> GOLD[("Gold<br/>revenue per minute")]
    GOLD -.-> C1["Dashboard"]
    GOLD -.-> C2["API with a cache"]
    SILVER -.-> C3["Alerts"]

    classDef todo stroke-dasharray: 5 5
    class GOLD,C1,C2,C3 todo
```

Solid lines: done for M1. Dashed lines: planned for M2.

| Stage | Choice | Why |
|---|---|---|
| Bronze | Raw text in Delta, append only | We can rebuild Silver if our cleaning has a bug |
| Silver | `MERGE` on `event_id` | Duplicates, late events and replays never create two rows |
| Restart | One checkpoint per job | Each job continues where it stopped |
