"""Ray 版（apps/converter）と Spark 版の出力を、セッション・データセットごとに照らし合わせる。

既定で照合するのは frames だけ。Ray 版はフェーズ 7 から telemetry（imu / gnss）を Iceberg の表に書き、
derived/telemetry/ の Parquet を更新しなくなったため（古い Parquet と比べても意味がない）。
--dataset imu などで指定すれば telemetry も比べられる（フェーズ 7 より前の出力どうしを比べるとき）。

ファイルの名前・分け方・row group は両者で違うので、ファイル単位では比べられない。そこで中身を比べる:
- 行数
- 中身のハッシュ: 行ごとに全列の xxhash64 を取り、セッションごとに足し合わせる（行の順番に依らない）

読むのも Spark で行う（S3 の設定が変換と同じで済む）。型の違いは、比べる前にそろえる:
- timestamp 列: Ray 版はナノ秒、Spark 版はマイクロ秒 → どちらもナノ秒の整数（int64）にする
- パスのパーティション（Ray 版 session_id=、Spark 版 session=）は読まず、ファイルの中の列（session_id など）で束ねる
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

from converter.layout import DATASETS

# 既定で照合するデータセット（DatasetSpec.name）
DEFAULT_DATASETS = frozenset({"frames_front"})


@dataclass(frozen=True)
class SessionDiff:
    """あるセッション・あるデータセットの照合結果。"""

    session_id: str
    dataset: str
    ray_rows: int
    spark_rows: int
    ray_hash: str
    spark_hash: str

    @property
    def ok(self) -> bool:
        return self.ray_rows == self.spark_rows and self.ray_hash == self.spark_hash


def _read(spark: SparkSession, uri: str) -> DataFrame | None:
    """データセットのディレクトリの Parquet を全部読む。パーティションの推定はしない（ファイルの列だけを使う）。"""
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    if not path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).exists(path):
        return None
    # recursiveFileLookup: 下のディレクトリのファイルを全部読み、パスからパーティションの列を作らない
    return spark.read.option("recursiveFileLookup", "true").parquet(uri)


def _normalized(df: DataFrame, columns: list[str]) -> list[Column]:
    """比べるための列。timestamp 型の列はナノ秒の整数にする（Ray 版はもともと整数で読まれる）。"""
    cols: list[Column] = []
    for name in columns:
        if isinstance(df.schema[name].dataType, TimestampType):
            cols.append((F.unix_micros(F.col(name)) * F.lit(1000)).alias(name))
        else:
            cols.append(F.col(name))
    return cols


def _summarize(df: DataFrame, columns: list[str]) -> dict[str, tuple[int, str]]:
    """session_id → (行数, ハッシュの合計)。"""
    row_hash = F.xxhash64(*_normalized(df, columns)).cast("decimal(38,0)")
    rows = df.groupBy("session_id").agg(F.count(F.lit(1)).alias("n"), F.sum(row_hash).alias("h")).collect()
    return {r["session_id"]: (int(r["n"]), str(r["h"])) for r in rows}


def compare(
    spark: SparkSession,
    ray_uri: str,
    spark_uri: str,
    session_ids: set[str] | None = None,
    datasets: set[str] | frozenset[str] = DEFAULT_DATASETS,
) -> list[SessionDiff]:
    """Ray 版の出力（ray_uri の下）と Spark 版の出力（spark_uri の下）を、datasets のデータセットについて照らし合わせる。"""
    unknown = set(datasets) - {spec.name for spec in DATASETS.values()}
    if unknown:
        raise ValueError(f"知らないデータセットです: {sorted(unknown)}")
    # Ray 版の timestamp はナノ秒（Parquet の TIMESTAMP(NANOS)）。Spark はそのままでは読めないので、整数として読む
    spark.conf.set("spark.sql.legacy.parquet.nanosAsLong", "true")
    diffs: list[SessionDiff] = []
    for spec in DATASETS.values():
        if spec.name not in datasets:
            continue
        ray_df = _read(spark, f"{ray_uri.rstrip('/')}/{spec.prefix}")
        spark_df = _read(spark, f"{spark_uri.rstrip('/')}/{spec.prefix}")
        frames = [d for d in (ray_df, spark_df) if d is not None]
        if not frames:
            continue
        # 両方にある列だけを比べる（Spark 版のパーティションの列などは入らない）
        columns = sorted(set.intersection(*(set(d.columns) for d in frames)))
        ray_sum = _summarize(ray_df, columns) if ray_df is not None else {}
        spark_sum = _summarize(spark_df, columns) if spark_df is not None else {}
        for sid in sorted(set(ray_sum) | set(spark_sum)):
            if session_ids and sid not in session_ids:
                continue
            (rn, rh), (sn, sh) = ray_sum.get(sid, (0, "")), spark_sum.get(sid, (0, ""))
            diffs.append(SessionDiff(sid, spec.name, rn, sn, rh, sh))
    return diffs


def format_diffs(diffs: list[SessionDiff]) -> str:
    """照合の結果を Markdown の表にする。"""
    lines = ["| session_id | データセット | 行数（Ray） | 行数（Spark） | 一致 |", "|---|---|---|---|---|"]
    for d in diffs:
        lines.append(f"| {d.session_id} | {d.dataset} | {d.ray_rows} | {d.spark_rows} | {'OK' if d.ok else '**違う**'} |")
    bad = sum(1 for d in diffs if not d.ok)
    lines.append(f"\n{len(diffs)} 組のうち 一致 {len(diffs) - bad} / 違う {bad}")
    return "\n".join(lines)
