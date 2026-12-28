# Sample datasets

Use `small/demo-sales.csv` or `small/demo-sales.parquet` for the main demonstration. They contain the same 82 records: 80 synthetic complete sales, one duplicated record, and one incomplete record. Selecting both cleaning rules produces 80 rows with no missing values.

| File | Purpose |
|---|---|
| small/demo-sales.csv | One dataset for all required analytics and preparation |
| small/demo-sales.parquet | Equivalent Parquet upload |
| small/orders.csv | Small CSV group totals and cleaning |
| small/orders.json | JSON upload and cleaning |
| small/housing-regression.csv | Synthetic housing regression exercise |
| small/monthly-sales.csv | Time aggregation |
| invalid/uneven-columns.csv | Reject invalid CSV |
| invalid/malformed.json | Reject invalid JSON |

The sample data is synthetic. For the three-million-row scaling workload run `npm run benchmark:generate` from the project root, then upload the generated CSV once. The generated data is not shipped to keep this archive small. See the project README for exact benchmark parameters and instructions.
