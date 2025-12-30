import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, struct, to_json, sha2, concat_ws, current_timestamp
import json

CANONICAL_COLS = ["record_id", "source"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset-id", required=True)
    parser.add_argument("--input", required=True, help="Path to CSV or JSONL")
    parser.add_argument("--out", required=True, help="Output dir")
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName(f"chemostream-normalize-{args.dataset_id}")
        .getOrCreate()
    )

    inp = args.input
    out_dir = args.out
    os.makedirs(out_dir, exist_ok=True)

    # Read CSV (MVP). Extend to JSONL later.
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(inp)

    # Ensure we have record_id; if missing, generate deterministic id from row content.
    if "record_id" not in df.columns:
        df = df.withColumn("record_id", sha2(to_json(struct(*df.columns)), 256))

    if "source" not in df.columns:
        df = df.withColumn("source", lit("unknown"))

    # payload = all columns except record_id/source
    payload_cols = [c for c in df.columns if c not in CANONICAL_COLS]
    payload_struct = struct(*[col(c) for c in payload_cols]).alias("payload")

    canonical = (
        df.select(
            col("record_id").cast("string").alias("record_id"),
            col("source").cast("string").alias("source"),
            payload_struct,
        )
        .withColumn(
            "meta",
            struct(
                lit(args.dataset_id).alias("dataset_id"),
                current_timestamp().alias("ingested_at"),
            ),
        )
    )

    # Write canonical JSONL (one record per line)
    tmp_out = os.path.join(out_dir, "_parts")
    (
        canonical.select(to_json(struct("record_id", "source", "payload", "meta")).alias("json"))
        .write.mode("overwrite")
        .text(tmp_out)
    )

    # Merge parts to a single normalized.jsonl (small datasets)
    # For large, keep partitioned outputs.
    parts = [f for f in os.listdir(tmp_out) if f.startswith("part-")]
    final_path = os.path.join(out_dir, "normalized.jsonl")

    # Collect in driver (OK for MVP). Later do distributed merge or keep parts.
    merged = spark.read.text([os.path.join(tmp_out, p) for p in parts])
    merged.coalesce(1).write.mode("overwrite").text(os.path.join(out_dir, "_single"))

    # Rename output to normalized.jsonl
    single_dir = os.path.join(out_dir, "_single")
    single_part = [f for f in os.listdir(single_dir) if f.startswith("part-")][0]
    os.replace(os.path.join(single_dir, single_part), final_path)

    # Clean temp dirs (best effort)
    # (Spark writes directories; we leave them for now in MVP)

    raw_count = df.count()
    norm_count = canonical.count()

    print(f"[OK] dataset_id={args.dataset_id} raw_rows={raw_count} normalized_rows={norm_count}")
    print(f"[OK] normalized_jsonl={final_path}")


    summary = {
    "dataset_id": args.dataset_id,
    "raw_rows": int(raw_count),
    "normalized_rows": int(norm_count),
    "normalized_jsonl": final_path,
}

    summary_path = os.path.join(out_dir, "normalize_summary.json")
    with open(summary_path, "w") as f:
        json.dump(summary, f)

    print(f"[OK] summary_json={summary_path}")

    spark.stop()


if __name__ == "__main__":
    main()
