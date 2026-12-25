-- Azure SQL alert store for the cold-chain streaming pipeline.
-- Stream Analytics (AlertOutput) and/or Databricks write alert rows here;
-- window aggregates land in ADLS Gen2 gold (or the gold_window_aggregates
-- table below if you prefer everything in SQL for Power BI).

CREATE TABLE dbo.temperature_alerts (
    alert_id            NVARCHAR(64)  NOT NULL PRIMARY KEY,  -- idempotent key
    alert_type          NVARCHAR(32)  NOT NULL,  -- temperature_breach | sensor_dropout
    truck_id            NVARCHAR(16)  NOT NULL,
    episode_start       DATETIME2     NOT NULL,
    detected_at         DATETIME2     NOT NULL,
    latest_temperature_c FLOAT        NULL,
    detail              NVARCHAR(400) NULL,
    created_at          DATETIME2     NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE INDEX IX_alerts_truck_detected
    ON dbo.temperature_alerts (truck_id, detected_at);

CREATE TABLE dbo.gold_window_aggregates (
    truck_id             NVARCHAR(16) NOT NULL,
    window_start         DATETIME2    NOT NULL,
    window_end           DATETIME2    NOT NULL,
    reading_count        INT          NOT NULL,
    avg_temperature_c    FLOAT        NOT NULL,
    min_temperature_c    FLOAT        NOT NULL,
    max_temperature_c    FLOAT        NOT NULL,
    breach_reading_count INT          NOT NULL,
    compliance_pct       FLOAT        NOT NULL,
    CONSTRAINT PK_gold_window PRIMARY KEY (truck_id, window_start)
);
