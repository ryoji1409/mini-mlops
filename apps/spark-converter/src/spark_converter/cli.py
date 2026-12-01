"""コマンドラインの入口（spark-submit から起動する）。

    spark-converter convert --raw URI --out URI [--force] [--device-id ID ...] [--summary-file PATH] [--image NAME]
    spark-converter compare --ray URI --spark URI [--session-id ID ...] [--dataset NAME ...] [--fail-on-diff]

クラスタでは SparkApplication の mainApplicationFile（/opt/spark-converter/main.py）として spark-submit で動く。
SparkSession は getOrCreate() で受け取るだけで、設定（S3 の接続先・認証・executor の数など）はコードに書かない。
すべて spark-submit / SparkApplication の側で渡す（環境を替えても、コードは同じまま動かすため）。
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path


def _bool(value: str) -> bool:
    if value.lower() in ("true", "1", "yes"):
        return True
    if value.lower() in ("false", "0", "no", ""):
        return False
    raise argparse.ArgumentTypeError(f"true / false で指定してください: {value}")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="spark-converter", description="MCAP → Parquet 変換（Spark 版）と、Ray 版との照合")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("convert", help="未処理のセッションを変換する")
    p.add_argument("--raw", required=True, help="raw ゾーン（例 s3a://raw）")
    p.add_argument("--out", required=True, help="出力先（例 s3a://derived/spark）")
    p.add_argument("--force", type=_bool, nargs="?", const=True, default=False, help="変換済み・隔離済みのセッションも作り直す")
    p.add_argument("--device-id", action="append", help="対象のデバイス（複数可）。省略すると全デバイス")
    p.add_argument("--summary-file", type=Path, help="結果の集計（JSON）を書き出すファイル")
    p.add_argument("--image", help="実行中のイメージ名（マニフェストに記録するだけ）")

    p = sub.add_parser("compare", help="Ray 版と Spark 版の出力を照らし合わせる")
    p.add_argument("--ray", required=True, help="Ray 版の出力（例 s3a://derived）")
    p.add_argument("--spark", required=True, help="Spark 版の出力（例 s3a://derived/spark）")
    p.add_argument("--session-id", action="append", help="照合するセッション（複数可）。省略すると全部")
    p.add_argument("--dataset", action="append", help="照合するデータセット（imu / gnss / frames_front、複数可）。省略すると frames_front だけ")
    p.add_argument("--fail-on-diff", type=_bool, nargs="?", const=True, default=False, help="違いがあれば終了コード 1")
    return parser


def _spark():
    from pyspark.sql import SparkSession

    return SparkSession.builder.appName("spark-converter").getOrCreate()


def _cmd_convert(args: argparse.Namespace) -> int:
    from spark_converter.job import run_convert

    report = run_convert(_spark(), args.raw, args.out, force=args.force, device_ids=set(args.device_id or []) or None, image=args.image)
    summary = report.summary()
    logging.getLogger("spark_converter").info("変換結果: %s", json.dumps(summary, ensure_ascii=False))
    if args.summary_file:
        args.summary_file.write_text(json.dumps(summary, ensure_ascii=False) + "\n")
    # 隔離があっても成功（Ray 版と同じ）。処理側の問題（failed）があれば 1 にして、ワークフローを失敗にする
    return 1 if report.failed else 0


def _cmd_compare(args: argparse.Namespace) -> int:
    from spark_converter.compare import DEFAULT_DATASETS, compare, format_diffs

    datasets = set(args.dataset) if args.dataset else DEFAULT_DATASETS
    diffs = compare(_spark(), args.ray, args.spark, set(args.session_id or []) or None, datasets)
    print(format_diffs(diffs))
    return 1 if args.fail_on_diff and any(not d.ok for d in diffs) else 0


def main(argv: list[str] | None = None) -> int:
    from converter.discover import UnknownDeviceError

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s", stream=sys.stderr)
    args = _parser().parse_args(argv)
    handler = {"convert": _cmd_convert, "compare": _cmd_compare}[args.command]
    try:
        return handler(args)
    except UnknownDeviceError as e:
        # 存在しないデバイスの指定は、1 行のエラーにして失敗（終了コード 1）にする（Ray 版と同じ）
        logging.getLogger("spark_converter").error("%s", e)
        return 1


if __name__ == "__main__":
    sys.exit(main())
