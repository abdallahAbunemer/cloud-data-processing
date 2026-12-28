"""Local Spark correctness tests; never substitutes for actual EMR runs."""

import tempfile
from pathlib import Path
from pyspark.sql import SparkSession
from emr_job import normalize, read_dataset, execute, write_summary

spark = (
    SparkSession.builder.master("local[2]")
    .appName("EMR job tests")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.jsonGenerator.ignoreNullFields", "false")
    .config("spark.sql.ansi.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
try:
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        data = [
            (i % 3, float(i), float(2 * i + 3), "2026-01-%02d" % (i % 28 + 1)) for i in range(50)
        ]
        raw = spark.createDataFrame(data, ["category", "x", "y", "date"])
        raw = raw.union(raw.limit(1)).union(
            spark.createDataFrame([(0, None, 1.0, "2026-01-01")], raw.schema)
        )
        raw.write.parquet(str(root / "input"))
        df, names = normalize(read_dataset(spark, str(root / "input"), "parquet"))
        df = df.cache()

        def run(kind, **options):
            r = execute(spark, df, names, {"kind": kind, **options}, str(root / kind))
            write_summary(spark, str(root / kind / "summary"), r)
            print("PASS", kind, flush=True)
            return r

        p = run("profile")["profile"]
        assert p["rowCount"] == 52 and p["columnCount"] == 4 and p["missingValueCount"] == 1
        assert run("clean", dropMissing=True, deduplicate=True)["profile"]["rowCount"] == 50
        assert spark.read.parquet(str(root / "clean" / "data")).count() == 50
        assert run("filter", column="x", operator="gt", value=45)["resultCount"] == 4
        assert run("sort", column="x", direction="desc")["rows"][0]["x"] == 49
        assert run("group", groupBy="category", sumColumn="y")["resultCount"] == 3
        assert run("stats", column="x")["statistics"]["count"] == 51
        assert (
            run(
                "time_aggregation",
                timeColumn="date",
                valueColumn="y",
                interval="month",
                aggregate="sum",
            )["resultCount"]
            == 1
        )
        assert (
            run("feature_analysis", target="y", features=["x"])["analysis"][0]["pearsonCorrelation"]
            > 0.99
        )
        assert run("regression", target="y", features=["x"])["rmse"] < 0.001
        assert len(run("clustering", features=["x", "y"], k=3)["clusters"]) == 3
        df.unpersist()
        for fmt, content in [("csv", "a,b\n1,2\n3,4\n"), ("json", '[{"a":1,"b":2},{"a":3,"b":4}]')]:
            src = root / ("input." + fmt)
            src.write_text(content)
            frame, fields = normalize(read_dataset(spark, str(src), fmt))
            assert (
                execute(spark, frame, fields, {"kind": "profile"}, str(root / fmt))["profile"][
                    "rowCount"
                ]
                == 2
            )
            print("PASS", fmt, "reader", flush=True)
finally:
    spark.stop()
