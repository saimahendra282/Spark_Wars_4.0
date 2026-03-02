# SparkWars 4.0 - Use Case 2: Energy Grid Analytics Platform
## Architecture Documentation

---

##  Overall Solution Architecture

```mermaid
graph TB
    GEN[generate_all_data.py] --> SOURCES[8 Data Sources]
    SOURCES --> BRONZE[Bronze Layer<br/>B01-B10]
    SOURCES --> SILVER[Silver Layer<br/>DQ/CDC/SCD/SE]
    SOURCES --> GOLD[Gold Layer<br/>GL/BL/RN/PM/MON]
    
    BRONZE --> METRICS[66 Metrics]
    SILVER --> METRICS
    GOLD --> METRICS
    
    METRICS --> OUTPUT[submission_output.csv]

    style GEN fill:#E91E63,color:#fff
    style SOURCES fill:#2196F3,color:#fff
    style BRONZE fill:#FF9800,color:#fff
    style SILVER fill:#FFC107,color:#000
    style GOLD fill:#4CAF50,color:#fff
    style METRICS fill:#9C27B0,color:#fff
    style OUTPUT fill:#388E3C,color:#fff
```

---

##  Detailed: Bronze Layer Data Ingestion

```mermaid
graph LR
    GEN[generate_all_data.py] --> FILES[8 Data Files]
    FILES --> LOAD[File Loading<br/>JSON/CSV/Parquet]
    LOAD --> SPARK[Spark DataFrames]
    SPARK --> B01[B01: Smart Meter Count]
    SPARK --> B02[B02: Unique Meters]
    SPARK --> B03[B03: Unique Customers]
    SPARK --> B04[B04: Substation Count]
    SPARK --> B05[B05: Unique Substations]
    SPARK --> B06[B06: Billing CDC Count]
    SPARK --> B07[B07: Maintenance Count]
    SPARK --> B08[B08: Transformer Count]
    SPARK --> B09[B09: Customer Count]
    SPARK --> B10[B10: Renewable Count]

    style GEN fill:#E91E63,color:#fff
    style FILES fill:#2196F3,color:#fff
    style SPARK fill:#FF9800,color:#fff
```

---

##  Detailed: Data Quality Checks (DQ01-DQ10)

```mermaid
graph TB
    SM[Smart Meter] --> DQ01[DQ01: Anomalies]
    SM --> DQ02[DQ02: Tampered]
    SM --> DQ03[DQ03: Disconnected]
    SM --> DQ04[DQ04: Voltage Range]
    SM --> DQ05[DQ05: Frequency Range]
    
    ST[Substation] --> DQ06[DQ06: Active Alarms]
    ST --> DQ07[DQ07: Overheated]
    
    BC[Billing CDC] --> DQ08[DQ08: Fraud Cases]
    ML[Maintenance] --> DQ09[DQ09: Incomplete Tasks]
    RP[Renewable] --> DQ10[DQ10: Failed Inverters]
```

---

##  Detailed: CDC Operations Processing

```mermaid
graph TB
    CDC[Billing CDC Feed] --> OP1[DELETE: Op=1]
    CDC --> OP2[INSERT: Op=2]
    CDC --> OP4[UPDATE: Op=4]
    
    OP1 --> CDC03[CDC03: Delete Count]
    OP2 --> CDC01[CDC01: Insert Count]
    OP4 --> CDC02[CDC02: Update Count]
    CDC --> CDC04[CDC04: Unique Bills]
    
    OP2 --> ACTIVE[Active Records]
    OP4 --> ACTIVE
    ACTIVE --> CDC05[CDC05: Paid Status]
    ACTIVE --> CDC06[CDC06: Overdue Status]
    ACTIVE --> GOLD[Gold Billing Analytics]

    style OP1 fill:#F44336,color:#fff
    style OP2 fill:#4CAF50,color:#fff
    style OP4 fill:#FFC107,color:#000
    style ACTIVE fill:#2196F3,color:#fff
```

---

##  Detailed: SCD Type 2 Implementation

```mermaid
graph TB
    BASE[Transformer Base] --> EXPIRE[Expire Old]
    DELTA[Transformer Delta] --> MERGE[SCD2 Merge]
    BASE --> KEEP[Keep Unchanged]
    
    EXPIRE --> MERGE
    KEEP --> MERGE
    
    MERGE --> SCD01[SCD01: Total Rows]
    DELTA --> SCD02[SCD02: Updated Count]
    MERGE --> SCD03[SCD03: Expired Count]
    MERGE --> SCD04[SCD04: Current Count]
    
    CUSTOMER[Customer Master] --> SCD05[SCD05: Customer Total]
    CUSTOMER --> SCD06[SCD06: Active Customers]

    style BASE fill:#2196F3,color:#fff
    style DELTA fill:#FFC107,color:#000
    style EXPIRE fill:#F44336,color:#fff
    style KEEP fill:#4CAF50,color:#fff
```

---

##  Detailed: Schema Evolution Handling

```mermaid
graph LR
    OLD[Old Schema Files] --> MERGE[Schema Merge]
    NEW[New Schema Files] --> MERGE
    
    MERGE --> UNIFIED[Unified DataFrame]
    
    UNIFIED --> SE01[SE01: Curtailment NOT NULL]
    UNIFIED --> SE02[SE02: Curtailment NULL]
    UNIFIED --> SE03[SE03: Battery NOT NULL]
    FILES[File Count] --> SE04[SE04: Total Files]

    style OLD fill:#F44336,color:#fff
    style NEW fill:#4CAF50,color:#fff
    style MERGE fill:#FFC107,color:#000
```

---

##  Detailed: Gold Layer Analytics Pipeline

```mermaid
graph TB
    SM[Smart Meter Data] --> GL01[GL01: Total Consumption]
    SM --> GL02[GL02: Avg Consumption]
    SM --> GL03[GL03_*: Regional Analysis]

    BC[Active Billing Records] --> BL01[BL01: Total Amount]
    BC --> BL02[BL02: Avg Amount]
    BC --> BL03[BL03: Fraud Count]
    BC --> BL04[BL04: Fraud Amount]
    BC --> BL05[BL05_*: Payment Methods]

    RN[Renewable Data] --> RN01[RN01: Total Production]
    RN --> RN02[RN02: Grid Injection]
    RN --> RN03[RN03_*: Plant Types]

    style SM fill:#2196F3,color:#fff
    style BC fill:#FFC107,color:#000
    style RN fill:#4CAF50,color:#fff
```

---

##  Detailed: Predictive Maintenance & Monitoring

```mermaid
graph TB
    TM[Transformer Master] --> PM01[PM01: Avg Health]
    TM --> PM02[PM02: Critical Age]
    TM --> PM03[PM03: Critical Tier]
    
    ML[Maintenance Logs] --> PM04[PM04: Critical Tasks]
    ML --> PM05[PM05: Emergency Tasks]
    ML --> PM06[PM06: Avg Downtime]

    ST[Substation Data] --> MON01[MON01_*: Alarm Types]
    ST --> MON02[MON02: Breaker Trips]

    style TM fill:#2196F3,color:#fff
    style ML fill:#FF9800,color:#fff
    style ST fill:#9C27B0,color:#fff
```

---

##  Detailed: Metrics Collection & Export

```mermaid
graph TB
    B[Bronze: 10] --> UNION[Union All Metrics]
    DQ[Data Quality: 10] --> UNION
    CDC[CDC Ops: 6] --> UNION
    SCD[SCD Type 2: 6] --> UNION
    SE[Schema Evo: 4] --> UNION
    GL[Smart Meter: 7] --> UNION
    BL[Billing: 7] --> UNION
    RN[Renewable: 5] --> UNION
    PM[Maintenance: 6] --> UNION
    MON[Monitoring: 5] --> UNION
    
    UNION --> VALIDATE[Validate 66 Metrics]
    VALIDATE --> FORMAT[Format & Export]
    FORMAT --> OUTPUT[submission_output.csv]

    style UNION fill:#9C27B0,color:#fff
    style OUTPUT fill:#4CAF50,color:#fff
```

---

##  Data Flow Summary

```mermaid
flowchart TD
    START([Start]) --> GEN[Generate Data]
    GEN --> LOAD[Load & Process]
    LOAD --> BRONZE[Bronze: 10 Metrics]
    LOAD --> SILVER[Silver: 26 Metrics]
    LOAD --> GOLD[Gold: 30 Metrics]
    
    BRONZE --> COLLECT[Collect All]
    SILVER --> COLLECT
    GOLD --> COLLECT
    
    COLLECT --> EXPORT[Export CSV]
    EXPORT --> END([Complete])

    style GEN fill:#E91E63,color:#fff
    style COLLECT fill:#9C27B0,color:#fff
    style EXPORT fill:#4CAF50,color:#fff
```

---


