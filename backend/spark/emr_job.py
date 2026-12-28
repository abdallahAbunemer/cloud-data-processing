"""Standalone Spark 3.5 job for EMR. Inputs and outputs are S3 URIs."""

import argparse
import json
import math
import time

from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator, RegressionEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.regression import LinearRegression

PREVIEW = 100
GROUP_LIMIT = 1000


def finite(value):
    return value if value is not None and math.isfinite(value) else None


def json_rows(frame, limit=PREVIEW):
    return [json.loads(s) for s in frame.limit(limit).toJSON().collect()]


def read_dataset(spark, path, fmt):
    reader = spark.read
    if fmt == "csv":
        return (
            reader.option("header", True)
            .option("inferSchema", True)
            .option("escape", '"')
            .option("mode", "FAILFAST")
            .csv(path)
        )
    if fmt == "json":
        return reader.option("multiLine", True).option("mode", "FAILFAST").json(path)
    if fmt == "parquet":
        return reader.parquet(path)
    raise ValueError("Unsupported dataset format.")


def normalize(frame):
    names = frame.columns
    if (
        not names
        or any(not n.strip() for n in names)
        or len(set(n.lower() for n in names)) != len(names)
    ):
        raise ValueError("Use non-empty, unique column names.")
    safe = [f"c{i}" for i in range(len(names))]
    frame = frame.toDF(*safe)
    for field in frame.schema.fields:
        col = F.col(field.name)
        if isinstance(field.dataType, T.StringType):
            frame = frame.withColumn(field.name, F.when(F.trim(col) == "", None).otherwise(col))
        elif isinstance(field.dataType, (T.FloatType, T.DoubleType)):
            frame = frame.withColumn(
                field.name, F.when(F.isnan(col) | (F.abs(col) == float("inf")), None).otherwise(col)
            )
    return frame, dict(zip(names, safe))


def original(frame, names):
    return frame.select(*[F.col(safe).alias(name) for name, safe in names.items()])


def profile(frame, names):
    count = frame.count()
    columns = []
    # Profile wide schemas in batches.
    types = {f.name: f.dataType for f in frame.schema.fields}
    pairs = list(names.items())
    for offset in range(0, len(pairs), 24):
        group = pairs[offset : offset + 24]
        expressions = []
        for i, (_, safe) in enumerate(group):
            col, dtype = F.col(safe), types[safe]
            expressions.append(F.count(col).alias(f"n{i}"))
            if isinstance(dtype, T.NumericType):
                expressions.extend(
                    [
                        F.min(col).cast("double").alias(f"lo{i}"),
                        F.max(col).cast("double").alias(f"hi{i}"),
                        F.avg(col).cast("double").alias(f"avg{i}"),
                    ]
                )
        row = frame.agg(*expressions).first()
        for i, (name, safe) in enumerate(group):
            dtype = types[safe]
            numeric = isinstance(dtype, T.NumericType)
            kind = (
                "number"
                if numeric
                else (
                    "boolean"
                    if isinstance(dtype, T.BooleanType)
                    else (
                        "text"
                        if isinstance(dtype, (T.StringType, T.DateType, T.TimestampType))
                        else dtype.simpleString()
                    )
                )
            )
            columns.append(
                dict(
                    name=name,
                    type=kind,
                    sparkType=dtype.simpleString(),
                    missing=count - row[f"n{i}"],
                    min=finite(row[f"lo{i}"]) if numeric else None,
                    max=finite(row[f"hi{i}"]) if numeric else None,
                    mean=finite(row[f"avg{i}"]) if numeric else None,
                )
            )
    return dict(
        rowCount=count,
        columnCount=len(columns),
        columns=columns,
        missingValueCount=sum(x["missing"] for x in columns),
        preview=json_rows(original(frame, names)),
    )


def numeric(frame, safe):
    if not isinstance(frame.schema[safe].dataType, T.NumericType):
        raise ValueError("Choose numeric columns for this operation.")
    return F.col(safe).cast("double")


def save_table(frame, output):
    frame.write.mode("overwrite").parquet(output + "/data")
    return True


def summarize_numeric(frame, col, row_count):
    n, lo, hi, mean = frame.agg(F.count(col), F.min(col), F.max(col), F.avg(col)).first()
    bins = []
    if n:
        if lo == hi:
            bins = [dict(lower=lo, upper=hi, count=n)]
        else:
            scale = max(abs(lo), abs(hi))
            width = (hi / scale - lo / scale) / 8
            if width > 0:
                bucket = F.greatest(
                    F.lit(0), F.least(F.lit(7), F.floor((col / scale - lo / scale) / width))
                )
                counts = {
                    r[0]: r[1]
                    for r in frame.where(col.isNotNull()).groupBy(bucket).count().collect()
                }
                bins = [
                    dict(
                        lower=lo if i == 0 else (lo / scale + i * width) * scale,
                        upper=hi if i == 7 else (lo / scale + (i + 1) * width) * scale,
                        count=counts.get(i, 0),
                    )
                    for i in range(8)
                ]
    return dict(
        count=n, missing=row_count - n, min=finite(lo), max=finite(hi), mean=finite(mean), bins=bins
    )


def execute(spark, frame, names, options, output):
    kind = options["kind"]

    def lookup(name):
        if name not in names:
            raise ValueError(f"Column not found: {name}")
        return names[name]

    if kind == "profile":
        return dict(profile=profile(frame, names))
    row_count = frame.count()
    if not row_count:
        raise ValueError("Select a dataset with at least one data row.")
    result = dict(
        kind=kind,
        rowCount=row_count,
        partitions=[{"id": i + 1} for i in range(frame.rdd.getNumPartitions())],
    )
    if kind in ("clean", "filter", "sort"):
        if kind == "clean":
            if options["dropMissing"]:
                frame = frame.dropna()
            if options["deduplicate"]:
                frame = frame.dropDuplicates()
        else:
            item = F.col(lookup(options["column"]))
            if kind == "filter":
                op, target = options["operator"], options.get("value")
                if op == "missing":
                    condition = item.isNull()
                elif op == "contains":
                    condition = F.lower(item.cast("string")).contains(str(target).lower())
                elif op in ("gt", "lt"):
                    item = numeric(frame, lookup(options["column"]))
                    condition = item > target if op == "gt" else item < target
                elif isinstance(target, str):
                    condition = F.lower(item.cast("string")) == target.lower()
                else:
                    condition = item == target
                frame = frame.where(condition)
            else:
                order = (
                    item.desc_nulls_last()
                    if options["direction"] == "desc"
                    else item.asc_nulls_last()
                )
                frame = frame.orderBy(order)
        count = frame.count()
        result.update(
            format="json",
            fields=list(names),
            rows=json_rows(original(frame, names)),
            resultCount=count,
            hasData=save_table(original(frame, names), output),
        )
        if kind == "clean":
            result["profile"] = profile(frame, names)
        return result
    if kind == "group":
        key = F.col(lookup(options["groupBy"]))
        amount = numeric(frame, lookup(options["sumColumn"]))
        groups = (
            frame.groupBy(key.alias("key"))
            .agg(
                F.count("*").alias("rows"),
                F.count(amount).alias("values"),
                F.sum(amount).alias("total"),
            )
            .orderBy(F.col("key").asc_nulls_last())
        )
        result.update(
            groupBy=options["groupBy"],
            sumColumn=options["sumColumn"],
            groups=json_rows(groups, GROUP_LIMIT),
            resultCount=groups.count(),
            hasData=save_table(groups, output),
        )
        return result
    if kind == "stats":
        result.update(
            column=options["column"],
            statistics=summarize_numeric(
                frame, numeric(frame, lookup(options["column"])), row_count
            ),
        )
        return result
    if kind == "time_aggregation":
        event = F.try_to_timestamp(F.col(lookup(options["timeColumn"])).cast("string"))
        amount = numeric(frame, lookup(options["valueColumn"]))
        valid = frame.select(
            F.date_trunc(options["interval"], event).alias("period"), amount.alias("amount")
        ).dropna()
        aggregate = F.sum("amount") if options["aggregate"] == "sum" else F.avg("amount")
        groups = (
            valid.groupBy("period")
            .agg(F.count("*").alias("rowCount"), aggregate.alias("value"))
            .orderBy("period")
        )
        groups = groups.withColumn("period", F.date_format("period", "yyyy-MM-dd"))
        count = valid.count()
        if not count:
            raise ValueError("No valid date/value pairs. Choose another date column or operation.")
        result.update(
            {k: options[k] for k in ("timeColumn", "valueColumn", "interval", "aggregate")}
        )
        result.update(
            validCount=count,
            excludedCount=row_count - count,
            groups=json_rows(groups, GROUP_LIMIT),
            resultCount=groups.count(),
            hasData=save_table(groups, output),
        )
        return result
    features = options["features"]
    feature_cols = [f"feature_{i}" for i in range(len(features))]
    expressions = [
        numeric(frame, lookup(name)).alias(safe) for name, safe in zip(features, feature_cols)
    ]
    if kind in ("regression", "feature_analysis"):
        expressions.append(numeric(frame, lookup(options["target"])).alias("target"))
    values = frame.select(*expressions)
    result["features"] = features
    if kind == "feature_analysis":
        metrics = []
        for i, safe in enumerate(feature_cols):
            col = F.col(safe)
            metrics.extend(
                [
                    F.count(F.when(F.col("target").isNotNull(), col)).alias(f"n{i}"),
                    F.corr("target", safe).alias(f"r{i}"),
                    F.avg(col).alias(f"m{i}"),
                    F.stddev_pop(col).alias(f"s{i}"),
                ]
            )
        agg = values.agg(*metrics).first()
        result.update(
            target=options["target"],
            resultCount=row_count,
            analysis=[
                dict(
                    feature=name,
                    pairedCount=agg[f"n{i}"],
                    pearsonCorrelation=finite(agg[f"r{i}"]),
                    mean=finite(agg[f"m{i}"]),
                    standardDeviation=finite(agg[f"s{i}"]),
                )
                for i, name in enumerate(features)
            ],
        )
        return result
    values = values.dropna()
    valid_count = values.count()
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
    assembled = assembler.transform(values)
    if kind == "regression":
        if valid_count < 10:
            raise ValueError("Regression needs at least 10 complete numeric rows.")
        train, test = assembled.randomSplit([0.8, 0.2], seed=42)
        train_count, test_count = train.count(), test.count()
        if train_count < 2 or not test_count:
            raise ValueError("Not enough training or test rows. Use a larger dataset.")
        model = LinearRegression(
            labelCol="target", featuresCol="features", maxIter=50, regParam=0.0
        ).fit(train)
        predictions = model.transform(test)
        metrics = {
            name: finite(
                RegressionEvaluator(
                    labelCol="target", predictionCol="prediction", metricName=name
                ).evaluate(predictions)
            )
            for name in ("rmse", "mae", "r2")
        }
        table = predictions.select(
            F.col("target").alias("actual"), F.col("prediction").alias("predicted")
        )
        result.update(
            target=options["target"],
            trainingCount=train_count,
            testCount=test_count,
            resultCount=test_count,
            intercept=float(model.intercept),
            coefficients=[float(v) for v in model.coefficients],
            predictions=json_rows(table, 20),
            hasData=save_table(table, output),
            **metrics,
        )
        return result
    if kind == "clustering":
        k = options["k"]
        if valid_count <= k or values.distinct().count() < k:
            raise ValueError(
                "K-means needs more complete rows than k and at least k distinct feature rows."
            )
        scaled = (
            StandardScaler(
                inputCol="features", outputCol="scaledFeatures", withMean=True, withStd=True
            )
            .fit(assembled)
            .transform(assembled)
        )
        model = KMeans(k=k, seed=42, maxIter=50, featuresCol="scaledFeatures").fit(scaled)
        predicted = model.transform(scaled)
        groups = (
            predicted.groupBy("prediction")
            .agg(F.count("*"), *[F.avg(c) for c in feature_cols])
            .orderBy("prediction")
            .collect()
        )
        if len(groups) != k:
            raise ValueError("Choose fewer clusters or a different set of features.")
        silhouette = finite(
            ClusteringEvaluator(featuresCol="scaledFeatures", metricName="silhouette").evaluate(
                predicted
            )
        )
        assignment_name = "cluster"
        while assignment_name in features:
            assignment_name += "_"
        table = predicted.select(
            *[F.col(c).alias(n) for c, n in zip(feature_cols, features)],
            F.col("prediction").alias(assignment_name),
        )
        # Row numbers refer to the preview.
        samples = json_rows(table, 20)
        result.update(
            k=k,
            validCount=valid_count,
            resultCount=valid_count,
            silhouette=silhouette,
            clusters=[dict(cluster=r[0], count=r[1], centroid=list(r[2:])) for r in groups],
            assignments=[
                dict(rowNumber=i + 1, cluster=r[assignment_name]) for i, r in enumerate(samples)
            ],
            hasData=save_table(table, output),
        )
        return result
    raise ValueError("Unknown operation.")


def write_summary(spark, location, value):
    spark.createDataFrame([(json.dumps(value, allow_nan=False),)], ["value"]).coalesce(
        1
    ).write.mode("overwrite").text(location)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--format", required=True, choices=["csv", "json", "parquet"])
    parser.add_argument("--output", required=True)
    parser.add_argument("--operation", required=True)
    parser.add_argument("--partitions", type=int, default=0)
    args = parser.parse_args()
    spark = (
        SparkSession.builder.appName("Parallel Data Processing")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.jsonGenerator.ignoreNullFields", "false")
        .getOrCreate()
    )
    try:
        start = time.monotonic()
        frame, names = normalize(read_dataset(spark, args.input, args.format))
        if args.partitions:
            frame = frame.repartition(args.partitions)
        frame.persist()
        try:
            result = execute(spark, frame, names, json.loads(args.operation), args.output)
            result.update(engine="spark", elapsedMs=round((time.monotonic() - start) * 1000))
            write_summary(spark, args.output + "/summary", result)
        finally:
            frame.unpersist()
    except Exception as error:
        try:
            write_summary(spark, args.output + "/error", {"error": str(error)[:1500]})
        except Exception:
            pass
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
