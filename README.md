# E-commerce Analytics with Apache Spark and Scala

A batch data pipeline that ingests e-commerce data in four formats, validates it, enriches it with time and customer features, and produces business reports per merchant and per customer cohort.

Author: Christian Mugeni Kanza. Data Engineering project, Master's in AI & Data Science, Dakar Institute of Technology (2026).

## What the pipeline does

```
transactions.csv ─┐
users.json ───────┤   1. Ingestion      explicit schemas, multi-format reads
products.parquet ─┤   2. Validation     business rules, rejected-row counts
merchants.csv ────┘   3. Enrichment     joins, time-feature UDF, window functions
                      4. Analytics      merchant report, cohort retention
                      5. Output         CSV and Parquet in output/
```

| Step | Where | Highlights |
|---|---|---|
| Ingestion | `DataIngestion.scala` | Explicit `StructType` schemas for transactions and users (with a nested array field), embedded schema for Parquet, schema inference for merchants, typed `Dataset[T]` via case classes |
| Validation | `DataIngestion.scala` | Rules per entity (positive amounts, age 16–100, rating 1–5, commission 0–1); counts of rows read and rejected; failures caught per source so one bad file stops the run cleanly |
| Enrichment | `DataTransformation.scala` | Broadcast join for the small merchants table; UDF extracting hour, weekday, month, weekend, day period, working hours; `row_number` per user with a deterministic tie-breaker; age brackets |
| Rolling features | `DataTransformation.scala` | 7-day sliding window per user (`rangeBetween` on epoch seconds): rolling spend and number of active days |
| Analytics | `Analytics.scala` | Merchant KPIs (revenue, customers, average basket, commission), rank within category and region, sales by age bracket (pivot); monthly cohort table for retention |
| Performance | `MainApp.scala` | `persist(MEMORY_AND_DISK_SER)` on reused datasets, explicit `unpersist` |

## Tech stack

Scala 2.12 · Apache Spark 3.5 (Spark SQL, DataFrame/Dataset API) · sbt 1.9 · Typesafe Config · sbt-assembly · JDK 17

## Data

The input data comes from the course and is **not included** in this repository. To run the pipeline, place these files in `src/main/resources/data/`:

| File | Format | Main fields |
|---|---|---|
| `transactions.csv` | CSV with header | `transaction_id, user_id, product_id, merchant_id, amount, timestamp (yyyyMMddHHmmss), location, payment_method, category` |
| `users.json` | JSON lines | `user_id, age, annual_income, city, customer_segment, preferred_categories[], registration_date` |
| `products.parquet/` | Parquet folder | `product_id, name, category, price, merchant_id, rating, stock` |
| `merchants.csv` | CSV with header | `merchant_id, name, category, region, commission_rate, establishment_date` |

Paths are set in `src/main/resources/application.conf`.

## Run it

Requirements: JDK 17 and sbt 1.9. Scala and Spark are downloaded by sbt.

```bash
sbt compile        # build
sbt run            # run locally (JVM options for Spark on JDK 17 are set in build.sbt)
sbt assembly       # fat JAR for spark-submit
spark-submit --class com.ecommerce.analytics.MainApp --master "local[*]" \
  target/scala-2.12/EcommerceAnalytics-assembly-0.1.jar
```

Results are written to `output/csv/` and `output/parquet/`.

On Windows without Hadoop, Spark prints a `winutils.exe` warning; it has no effect on a local run. `DataIngestion.readProducts` lists Parquet part files with `java.io.File` to avoid a known Hadoop `UnsatisfiedLinkError` on Windows.

## Project structure

```
build.sbt                         dependencies (Spark as "provided"), JVM options, assembly
project/                          sbt version and plugins
src/main/resources/application.conf
src/main/scala/com/ecommerce/
  models/                         case classes: Transaction, User, Product, Merchant, TimeFeatures
  analytics/
    DataIngestion.scala           reading and validation
    DataTransformation.scala      enrichment and window features
    Analytics.scala               merchant report and cohort analysis
    MainApp.scala                 pipeline entry point
```

## Limitations and next steps

- No unit tests yet. Next step: test the UDF and the validation rules on small in-memory DataFrames.
- The UDF could be replaced by built-in Spark functions (`hour`, `date_format`, `dayofweek`), which Spark can optimise better.
- The continuous integration only checks that the project compiles; it does not run the pipeline, since the data is not public.

## License

MIT, see [LICENSE](LICENSE).
