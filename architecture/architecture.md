# System Architecture

```mermaid
flowchart TD
    A[Kaggle Historical Dataset] --> C
    B[YouTube Data API] --> L1[Ingestion Lambda]
    L1 --> C[S3 Bronze Layer]

    C --> L2[Historical Reference Lambda]
    C --> L3[Live Transformation Lambda]
    C --> G1[Glue Bronze to Silver]

    L2 --> D[Silver Layer]
    L3 --> D
    G1 --> D

    D --> Q[Data Quality Lambda]
    Q --> V{Quality Passed?}
    V -->|Yes| G2[Glue Silver to Gold]
    V -->|No| F[Pipeline Failed]

    G2 --> E[S3 Gold Layer]
    E --> T1[Trending Analytics]
    E --> T2[Channel Analytics]
    E --> T3[Category Analytics]

    T1 --> H[Amazon Athena]
    T2 --> H
    T3 --> H

    SF[AWS Step Functions] -. Orchestrates .-> L1
    SF -. Orchestrates .-> L2
    SF -. Orchestrates .-> L3
    SF -. Orchestrates .-> G1
    SF -. Orchestrates .-> Q
    SF -. Orchestrates .-> G2

    style C fill:#cd7f32,color:#fff
    style D fill:#c0c0c0,color:#000
    style E fill:#ffd700,color:#000
    style F fill:#dc2626,color:#fff
    style SF fill:#9333ea,color:#fff
```
