# Architecture Deep Dive

## Data Flow

### Bronze → Silver → Gold

The Medallion Architecture ensures each layer has a clear contract:

**Bronze (Raw Zone)**
- Append-only, never modify
- Preserves original data exactly as received
- Adds lineage metadata: `_ingestion_ts`, `_source_name`, `_batch_date`, `_file_name`
- Partitioned by `_batch_date` for efficient incremental processing

**Silver (Cleansed Zone)**
- Type-safe schema enforced
- Nulls handled, duplicates removed
- PII masked via Unity Catalog column policies
- SCD Type 2 for customer dimension history

**Gold (Serving Zone)**
- Denormalized for BI query performance
- Z-ORDERED for column pruning efficiency
- Photon-enabled for sub-second latency
- CDF (Change Data Feed) enabled for downstream CDC

## Performance Patterns

- **Z-ORDER**: Applied on high-cardinality filter columns (customer_id, category, order_date)
- **Bloom Filters**: On join keys for large table scans
- **Auto-Optimize**: `optimizeWrite` + `autoCompact` on all Delta tables
- **Liquid Clustering** (future): Replace static partitioning for adaptive clustering
- **Photon Engine**: Vectorized execution for all Gold layer queries

## Unity Catalog Governance

```
ecommerce_lakehouse (Catalog)
├── bronze (Schema)        ← data_engineers only
├── silver (Schema)        ← data_engineers + data_analysts (filtered)
└── gold   (Schema)        ← all groups (RLS applied)
```

### Lineage Tracking
Unity Catalog automatically captures column-level lineage through all transformations,
enabling full audit trails from raw landing to BI dashboard.
