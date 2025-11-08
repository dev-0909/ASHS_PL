
# MonkDB Integration Report

This pipeline is **MonkDB-native**:
- All writes go directly to MonkDB using the official `monkdb` Python client.
- Star schema is created inside `{MONK_SCHEMA}` with append-only facts and idempotent dimensions (by PK).

## Time-Series Advantages Leveraged
1. **Time-typed primary keys** on `DIM_TIME.ts` and timestamp columns in facts enable efficient time-range scans.
2. **Append-only facts** align with OLAP/TS patterns; avoids locks/contention and simplifies recovery.
3. **Windowed analytics compatibility**: Upstream Spark computes rolling z-scores; MonkDB stores granular facts enabling downstream aggregations.
4. **Schema-aware queries**: Dimensions separated from facts allow fast `symbol` and `exchange` filters with minimal duplication.
5. **Operational simplicity**: Parameterized inserts via MonkDB client for safety; errors on duplicate dims are swallowed to keep idempotence.

## Notes
- `AGENT_MEMORY` exists to persist root-cause summaries and fix metadata for the agentic loop.
- Airflow’s root-cause agent queries MonkDB to summarize recent anomalies.
