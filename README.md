# Cloud-Based Parallel Data Processing Service

A web application for uploading datasets, processing them with Apache Spark on Amazon EMR, and viewing the results. Datasets, job history and outputs are stored in Amazon S3.

## Features

- Upload CSV, JSON and Parquet files and view a dataset profile.
- Clean missing values and duplicates, filter and sort rows.
- Run group totals, statistics, linear regression, K-means, feature analysis and time aggregation.
- Monitor jobs and download their results.
- Compare Spark performance at different cluster sizes.

## Project structure

| Folder | Purpose |
|---|---|
| `frontend/` | Next.js interface and API routes |
| `backend/src/` | Dataset validation, S3 storage and EMR job management |
| `backend/spark/` | PySpark processing and local correctness tests |
| `backend/` | Benchmark scripts and JavaScript tests |
| `sample-datasets/` | Synthetic example datasets |

## Setup

Requirements: Node.js 22 or later, AWS CLI v2, an S3 bucket and an EMR on EC2 cluster with Hadoop and Spark.

1. Create a private S3 bucket and an EMR cluster in the same region. The original setup uses Stockholm (`eu-north-1`), EMR 7.14.0, one `m5.xlarge` primary and one `m5.xlarge` core instance. Enable idle termination after 30 minutes. Wait for the cluster status to become **Waiting**.
2. Give the EMR EC2 instance profile bucket-level `s3:ListBucket` access, read access to `datasets/` and `scripts/`, read/write/delete access to `results/`, and write access to `logs/`. Keep the bucket private.
3. Sign in with a non-root AWS identity. For browser-based console credentials and AWS CLI 2.32.0 or later:

   ```powershell
   aws login --profile cloud-project
   aws sts get-caller-identity --profile cloud-project
   ```

   For IAM Identity Center, use `aws configure sso --profile cloud-project` and `aws sso login --profile cloud-project` instead. The local profile needs access to list the bucket, read/write datasets and results, upload the Spark script, and submit and describe EMR steps and list instances.
4. Upload the Spark script, replacing `your-s3-bucket` with your bucket:

   ```powershell
   aws s3 cp backend/spark/emr_job.py s3://your-s3-bucket/scripts/emr_job.py --profile cloud-project --region eu-north-1
   ```
5. Install dependencies and create the local configuration (PowerShell):

   ```powershell
   npm ci
   Copy-Item frontend/.env.example frontend/.env.local
   ```

   Set the region, profile, bucket name and active cluster ID in `frontend/.env.local`. Set `DEMO_USERNAME`, `DEMO_PASSWORD` (at least 24 characters; use a long random password), and `DEMO_ORIGIN` (the exact app origin without a trailing slash). Do not commit local environment files or credentials.
6. Start the app:

   ```powershell
   npm run dev
   ```

   Open http://127.0.0.1:3000. Restart the server after changing the environment settings. For a production build on your machine, run `npm run build` and `npm run start:local`. If PowerShell blocks npm scripts, use `npm.cmd` instead of `npm`.

The application runs locally, but all application Spark jobs run on AWS EMR. The app uses shared HTTP Basic authentication for a small, trusted demonstration. All data and job endpoints require the same credentials, and write requests must come from the configured origin. Use HTTPS for remote access. This is not a multi-user account system; every authorized visitor can access the same datasets and submit jobs. Keep the password private and use narrowly scoped AWS credentials. Never expose a public deployment with AWS access unless its authentication is configured and tested.

## Demonstration

Use `sample-datasets/small/demo-sales.csv`.

| Operation | Settings or results to check |
|---|---|
| Upload and profile | 82 rows, 6 columns, data types, missing counts, min, max and mean |
| Prepare data | Remove duplicates and missing values; 80 rows remain |
| Linear regression | Target: revenue; features: units, price; RMSE, MAE and R² |
| K-means | Features: units, price; k = 3; cluster sizes, centroids and silhouette |
| Feature analysis | Target: revenue; features: units, price; Pearson correlation |
| Time aggregation | Date: date; value: revenue; monthly sum |
| Group and sum | Group by region; sum revenue |

Job history shows status, submission/start/end times, errors and saved outputs. Use **View result** and the download links to check the JSON summary or Parquet data. Test JSON and Parquet uploads using `orders.json` and `demo-sales.parquet` in the sample folder. The `invalid/` folder contains files for testing validation.

Full prepared tables, group totals, time aggregates, predictions and cluster assignments are saved as Parquet parts in `results/jobs/<job-id>/data/`. Download all parts for the complete table. Statistics and feature analysis use summary JSON. Previews are limited to 100 rows or 1,000 groups.

## Performance evaluation

Generate a reproducible synthetic sales dataset:

```powershell
npm run benchmark:generate
```

The default dataset contains 3 million rows, six columns (order ID, region, units, price, revenue and date), 200 possible regions and seed 872341. Upload `sample-datasets/large/benchmark-sales.csv` once and copy the dataset ID from the browser URL (`dataset=`). Use the same uploaded dataset for every run.

In the EMR **Instances (Hardware)** tab, resize the core group to 1, 2, 4 and 8 workers. Keep the primary and worker instance types, Spark release and executor settings unchanged. Do not run jobs concurrently. Wait for each resize to finish before starting its benchmark.

```powershell
npm run benchmark -- YOUR_DATASET_UUID 1
# Resize to 2 workers and wait.
npm run benchmark -- YOUR_DATASET_UUID 2
# Resize to 4 workers and wait.
npm run benchmark -- YOUR_DATASET_UUID 4
# Resize to 8 workers and wait.
npm run benchmark -- YOUR_DATASET_UUID 8
npm run benchmark:report
```

The benchmark runs group-and-sum (region and revenue) and K-means (units and price, k = 4, seed 42) three times at each worker count. It uses 64 partitions, one executor per worker, 3 cores and 6 GiB memory per executor. These settings are intended for `m5.xlarge` workers; document any necessary adjustments. It checks the number of running core/task instances before and after every job.

Results are saved in `benchmarks/workers-*.json`, including the dataset size, step and job IDs, timestamps and execution times. Spark time includes reading, repartitioning, processing and writing the data, but excludes cluster provisioning, Spark startup and the final summary write. EMR step wall time is also recorded.

The report uses median Spark execution time:

- Speedup = 1-worker median time / current median time
- Efficiency = speedup / worker count × 100%

Open `benchmarks/report.html` for the chart and table, and use `benchmarks/report.csv` in the project report. Discuss the measured scaling and overhead from scheduling, shuffles and S3 I/O.

Check EC2 quotas and costs before resizing. If the required sizes are unavailable, document the available sizes and adapt the benchmark and report scripts before running them. Do not invent measurements. If a configuration fails, back up its incomplete results file before retrying. Terminate the cluster when finished.

## Tests

```powershell
npm test
npm run build
```

To run the local Spark correctness tests, install a Spark 3.5-compatible Java version and Python:

```powershell
pip install pyspark==3.5.8
npm run test:spark
```

Local tests do not replace cloud execution or performance benchmarks. Benchmark measurements must be collected from actual cloud runs.

## Limitations

- Upload limit: 256 MiB. CSV requires a header and consistent field counts; embedded newlines in quoted values are not accepted. JSON uses records in an object or array. Spark validates Parquet contents.
- Machine learning requires enough complete numeric rows. The interface explains when an operation is unsuitable.
- Row order is not guaranteed except in the sorted preview. Large distributed workloads are better suited to CSV or Parquet than multiline JSON.
- PDF and text uploads are not supported.

## References

- [AWS CLI sign-in](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-sign-in.html)
- [AWS SDK for JavaScript credentials](https://docs.aws.amazon.com/sdk-for-javascript/v3/developer-guide/setting-credentials-node.html)
- [Amazon EMR Spark steps](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-spark-submit-step.html)
- [Amazon EMR cluster resizing](https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-manage-resize.html)
