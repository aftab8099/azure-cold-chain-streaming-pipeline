# Architecture — Azure Cold-Chain Streaming Pipeline

## Diagram

```mermaid
flowchart LR
    subgraph Trucks["Refrigerated trucks (IoT sensors)"]
        S1[sensor T01]
        S2[sensor T02]
        S3[sensor ... T10]
    end

    subgraph EH["Azure Event Hubs"]
        HUB[cold-chain-events<br/>4 partitions, key = truck_id]
        CG1[consumer group<br/>stream-analytics]
        CG2[consumer group<br/>databricks]
    end

    subgraph ASA["Path A: Azure Stream Analytics"]
        Q[ASA query<br/>TIMESTAMP BY event_time<br/>5-min tumbling window<br/>LAG sustained-breach]
    end

    subgraph DBX["Path B: Databricks Structured Streaming"]
        SS[readStream Kafka endpoint<br/>watermark + dropDuplicates<br/>foreachBatch alerts]
    end

    subgraph ADLS["ADLS Gen2"]
        BRONZE[bronze<br/>raw events]
        SILVER[silver<br/>clean readings]
        GOLD[gold<br/>window aggregates]
        QUAR[quarantine<br/>malformed]
    end

    SQL[(Azure SQL<br/>temperature_alerts)]
    PBI[Power BI<br/>compliance dashboard]
    KV[Key Vault<br/>secrets]

    S1 --> HUB
    S2 --> HUB
    S3 --> HUB
    HUB --> CG1 --> Q
    HUB --> CG2 --> SS
    Q --> GOLD
    Q --> SQL
    SS --> SILVER
    SS --> GOLD
    SS --> SQL
    GOLD --> PBI
    SQL --> PBI
    KV -. secret at runtime .-> SS
```

## Local simulation mapping

The same flow runs on a laptop with no Azure subscription:

| Azure service | Local stand-in |
|---|---|
| IoT sensors | `src/generate_events.py` (seeded synthetic events) |
| Event Hubs | In-memory event list sorted by arrival time |
| ASA / Structured Streaming | `src/stream_processor.py` (micro-batches of 100) |
| ADLS Gen2 containers | `data/bronze`, `data/silver`, `data/gold`, `data/quarantine` |
| Azure SQL alert store | `data/alerts/alerts.json` |
| Power BI | `data/gold/truck_summary.csv` + window aggregates |

## Path A vs Path B: Stream Analytics or Structured Streaming?

Both paths are coded in this repo because choosing between them is a real
interview topic. You would run **one** of them in production (or ASA for
alerts + Spark for heavy history processing).

| | Azure Stream Analytics | Databricks Structured Streaming |
|---|---|---|
| Model | Declarative SQL-like query, fully managed | Code (PySpark), you manage the job/cluster |
| Best for | Filtering, windows, simple alerts, low ops | Complex logic, ML, Delta MERGE, joins with big tables |
| State / windows | Built-in, watermark via job settings | Built-in, `withWatermark` in code |
| Scaling | Streaming Units | Cluster size / autoscaling |
| Cost shape | Pay per SU while job runs | Pay for cluster while job runs |
| Team skill | SQL | Python/Spark |
| This project | `azure/stream_analytics/cold_chain_query.asaql` | `notebooks/01_structured_streaming.py` |

Rule of thumb: **ASA jab kaam SQL me ho jaye aur team chhoti ho;
Structured Streaming jab logic complex ho, Delta tables ke saath kaam ho,
ya wahi code batch me bhi chalana ho.**

## Event Hubs notes

- **Partitions (4):** ordering sirf ek partition ke andar guarantee hoti
  hai. Hum `truck_id` ko partition key rakhte hain, isliye ek truck ki
  readings hamesha order me milti hain. 4 partitions = 4 parallel readers.
- **Consumer groups:** har reader (ASA, Databricks) ka apna consumer group
  hai, isliye dono apna offset alag track karte hain aur ek dusre ke events
  nahi khaate. `$Default` group production me use mat karo.
- **Retention (1 day):** consumer down ho jaye to 1 din ke events replay
  ho sakte hain. Zyada chahiye to 7 din tak badha sakte ho (Standard).
- **Capture:** Event Hubs khud raw events ko ADLS bronze me Avro files me
  likh sakta hai, bina code ke. Bicep me cost bachane ke liye disabled
  hai; production me enable karna achha raw archive deta hai.

## Interview explanation guide (simple English)

Samjho, ratta mat maro. Flow samajh aana chahiye, exact words nahi.

**One-line summary:**
> "I built a real-time cold-chain monitoring pipeline on Azure. IoT
> temperature sensors in refrigerated trucks stream readings to Event
> Hubs; Stream Analytics / Databricks Structured Streaming processes them
> in event time with a 5-minute watermark, deduplicates, detects
> sustained temperature breaches outside the 2-8 degree vaccine range,
> writes window aggregates to ADLS gold and alerts to Azure SQL for
> Power BI."

**Layer by layer:**

1. **Event Hubs (ingestion)** — "Sensors seedha database me nahi likhte.
   Event Hubs ek buffer hai — lakhon events per second le sakta hai,
   partitions me baantta hai, aur consumer down ho to retention tak events
   rok ke rakhta hai."
2. **Event time vs processing time** — "Reading 10:00 baje li gayi lekin
   network delay se 10:03 par pahunchi. Report 10:00 wale window me jaani
   chahiye, 10:03 wale me nahi. Isliye hum event_time use karte hain,
   arrival time nahi."
3. **Watermark** — "Hum hamesha late data ka wait nahi kar sakte. Watermark
   matlab: 5 minute se zyada late event aaya to use drop kar do, window
   band kar do. Trade-off hai — completeness vs latency."
4. **Deduplication** — "Event Hubs at-least-once delivery deta hai, matlab
   retry me wahi event dobara aa sakta hai. event_id par dedup karke hum
   duplicate reading ko dobara count nahi karte."
5. **Sustained-breach alert** — "Ek reading 9 degree ho jaye to alert nahi
   bhejte — sensor glitch ho sakta hai. Lagataar 3 readings range ke bahar
   hon tab alert. Isse false alarms bahut kam ho jaate hain, aur ek
   episode me sirf ek alert jaata hai."
6. **Quarantine** — "Malformed readings (temperature 'ERR', humidity 150%)
   delete nahi karte, reason ke saath alag rakhte hain. Silent data loss
   production me dangerous hai."
7. **Gold windows** — "Har truck ke 5-minute window ka average/min/max
   temperature aur compliance % gold me jaata hai. Power BI seedha wahi
   padhta hai, raw events nahi."
8. **Honest limit (agar poochhein)** — "Data synthetic hai, simulator se
   banaya hai. Pipeline locally fully tested hai — watermark, dedup,
   alerts sab verify kiye hain. Azure resources ke Bicep, ASA query aur
   Databricks notebook ready hain; live deployment mera next step hai."

**Common follow-up questions to prepare:**

- *Batch vs streaming kab?* → Batch jab report din me ek baar chale aur
  data bada ho (sasta, simple). Streaming jab minutes me action lena ho —
  jaise vaccine kharab hone se pehle alert.
- *Exactly-once kaise milega?* → Source at-least-once hai. Exactly-once
  *effect* milta hai dedup (event_id) + idempotent sink (alert_id par
  MERGE / primary key) + checkpointing ke combination se.
- *Checkpointing kya hai?* → Streaming job apni progress (Kafka offsets +
  state) checkpoint me save karta hai. Restart par wahi se resume hota
  hai, na data khoya na dobara process hua.
- *Consumer group kyun?* → Har application ko stream ki apni copy aur apna
  offset chahiye. Ek hi group share karne se events bat jaate hain.
- *Late data bahut zyada ho to?* → Watermark badhao (latency badhegi), ya
  late data ko alag side-output me daal kar batch se correct karo.
- *Alert false positive kaise roke?* → Sustained rule (3 consecutive),
  ek episode = ek alert, aur sensor dropout ko alag alert type rakha.
- *Scale kaise karoge?* → Event Hubs partitions + throughput units badhao,
  ASA streaming units ya Spark cluster scale karo, partition key truck_id
  hi rakho taaki per-truck order bana rahe.
