-- Real-time Stream Analytics Query
-- Processes incoming events and performs aggregations

-- Input: EventHub stream
-- Output: PowerBI dataset, CosmosDB, Alerts

-- Real-time aggregations
WITH AggregatedData AS (
    SELECT
        Source,
        System.Timestamp() AS WindowEnd,
        COUNT(*) AS EventCount,
        AVG(Value) AS AvgValue,
        MIN(Value) AS MinValue,
        MAX(Value) AS MaxValue,
        STDEV(Value) AS StdDevValue
    FROM InputStream TIMESTAMP BY Timestamp
    GROUP BY Source, TumblingWindow(minute, 1)
),

-- Anomaly detection
Anomalies AS (
    SELECT
        Id,
        Timestamp,
        Value,
        Source,
        CASE 
            WHEN Value > (AVG(Value) OVER (PARTITION BY Source) + 3 * STDEV(Value) OVER (PARTITION BY Source)) THEN 'HIGH_ANOMALY'
            WHEN Value < (AVG(Value) OVER (PARTITION BY Source) - 3 * STDEV(Value) OVER (PARTITION BY Source)) THEN 'LOW_ANOMALY'
            ELSE 'NORMAL'
        END AS AnomalyType
    FROM InputStream TIMESTAMP BY Timestamp
),

-- Pattern detection
Patterns AS (
    SELECT
        Id,
        Timestamp,
        Value,
        Source,
        LAG(Value, 1) OVER (PARTITION BY Source ORDER BY Timestamp) AS PrevValue,
        LAG(Value, 2) OVER (PARTITION BY Source ORDER BY Timestamp) AS Prev2Value,
        CASE
            WHEN Value > LAG(Value, 1) OVER (PARTITION BY Source ORDER BY Timestamp) 
                 AND LAG(Value, 1) OVER (PARTITION BY Source ORDER BY Timestamp) > LAG(Value, 2) OVER (PARTITION BY Source ORDER BY Timestamp)
            THEN 'INCREASING_TREND'
            WHEN Value < LAG(Value, 1) OVER (PARTITION BY Source ORDER BY Timestamp) 
                 AND LAG(Value, 1) OVER (PARTITION BY Source ORDER BY Timestamp) < LAG(Value, 2) OVER (PARTITION BY Source ORDER BY Timestamp)
            THEN 'DECREASING_TREND'
            ELSE 'STABLE'
        END AS TrendPattern
    FROM InputStream TIMESTAMP BY Timestamp
)

-- Output to Power BI for real-time dashboard
SELECT
    Source,
    WindowEnd,
    EventCount,
    AvgValue,
    MinValue,
    MaxValue,
    StdDevValue
INTO PowerBIOutput
FROM AggregatedData;

-- Output anomalies to Cosmos DB
SELECT
    Id,
    Timestamp,
    Value,
    Source,
    AnomalyType,
    System.Timestamp() AS ProcessedAt
INTO CosmosDBOutput
FROM Anomalies
WHERE AnomalyType != 'NORMAL';

-- Output alerts for critical anomalies
SELECT
    Id,
    Timestamp,
    Value,
    Source,
    AnomalyType,
    'CRITICAL_ALERT' AS AlertType,
    System.Timestamp() AS AlertTime
INTO AlertOutput
FROM Anomalies
WHERE AnomalyType IN ('HIGH_ANOMALY', 'LOW_ANOMALY') AND Value > 90;

-- Output pattern analysis
SELECT
    Source,
    TrendPattern,
    COUNT(*) AS PatternCount,
    System.Timestamp() AS WindowEnd
INTO PatternOutput
FROM Patterns TIMESTAMP BY Timestamp
GROUP BY Source, TrendPattern, TumblingWindow(minute, 5);