# Resume bullets — Azure Cold-Chain Streaming Pipeline

Copy-ready lines. Numbers are from the verified local simulation run
(seed 42); data is synthetic and Azure deployment is the next step —
say exactly that if asked.

- Built a real-time cold-chain monitoring pipeline design on Azure
  (Event Hubs → Stream Analytics / Databricks Structured Streaming →
  ADLS Gen2 + Azure SQL) to detect vaccine temperature breaches
  (outside 2–8 °C) from refrigerated-truck IoT sensors.
- Implemented event-time processing with a 5-minute watermark,
  event-id deduplication and malformed-reading quarantine; local
  simulation processed 3,640 synthetic events in 37 micro-batches —
  3,565 clean readings, 40 duplicates dropped, 30 late events accepted
  within the watermark, 15 dropped as too late, 20 quarantined.
- Designed sustained-breach alerting (3 consecutive out-of-range
  readings, one alert per episode) plus sensor-dropout detection to
  avoid false alarms from single spikes; simulation raised 3 breach
  alerts and 1 dropout alert at 97.95% fleet temperature compliance,
  with 5-minute tumbling-window aggregates (716 gold rows) for Power BI.
- Wrote both processing paths — an ASA query (TIMESTAMP BY, LAG-based
  breach detection, tumbling windows) and a PySpark Structured Streaming
  notebook (Kafka endpoint, watermark, dropDuplicates, Delta sink,
  foreachBatch MERGE alerts) — plus Bicep IaC for Event Hubs, Stream
  Analytics, ADLS Gen2, Azure SQL and Key Vault with managed identities.
- Covered streaming logic with 17 pytest tests (sustained-breach rule,
  dedup, watermark late-event handling, window aggregation, dropout
  detection, full-run reconciliation).
