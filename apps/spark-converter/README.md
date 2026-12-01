# apps/spark-converter — MCAP → Parquet 変換器（Apache Spark 版）

## これは何か

フェーズ 2 の変換（[apps/converter](../converter/README.md)、Ray Data 版）と同じことを、**Apache Spark（PySpark）** で行う変換器です。
Ray 版との比較のために作りました（比較の結果は [docs/ray-vs-spark.md](../../docs/ray-vs-spark.md)）。

- raw ゾーン（`s3a://raw`）の MCAP を Spark の `binaryFile` で読み、Ray 版と同じ列の Parquet を `s3a://derived/spark` に書く
- 読み書きはすべて Spark の仕組み（Parquet は DataFrame の書き込み、マニフェストなど小さなファイルは Hadoop FileSystem API）。
  S3 の接続先・認証はコードに書かず、Spark の設定（`spark.hadoop.fs.s3a.*`）で渡す。EMR などのマネージドサービスにも同じコードで持っていける形
- MCAP の解釈・事前チェックの判定・デコード・列の作り方・記録の照合は、Ray 版の変換器の関数をライブラリとして使い回す（Ray 自体は入れない）
- クラスタでは Kubeflow Spark Operator の SparkApplication として、Kueue の data-processing キュー経由で動く（[pipelines/mcap-convert-spark.yaml](../../pipelines/mcap-convert-spark.yaml)）

| コマンド | 中身 |
|---|---|
| `spark-converter convert --raw URI --out URI [--force] [--device-id ID]` | 未処理のセッションを変換する。隔離があっても終了コード 0、処理側の失敗（failed）があれば 1 |
| `spark-converter compare --ray URI --spark URI [--dataset NAME ...] [--fail-on-diff]` | Ray 版と Spark 版の出力を、セッション・データセットごとに行数と中身のハッシュで照合する。既定は frames だけ（下の注意） |

クラスタでは `spark-submit … /opt/spark-converter/main.py convert …` の形で起動します（SparkApplication の `mainApplicationFile`）。

| ファイル | 役割 |
|---|---|
| `mcapio.py` | MCAP のバイト列 → 事前チェック（サイズ・sha256・summary・件数・型）とメッセージの表（Spark を使わない） |
| `hstore.py` | Hadoop FileSystem API の薄いラッパ（小さなファイルの読み書き・一覧・削除。driver の上だけで使う） |
| `discover.py` | 未処理のセッションを探す（判定の規則は Ray 版と同じ） |
| `records.py` | マニフェスト・隔離記録の中身（キーは Ray 版と同じ。converter の項目は Spark の版） |
| `job.py` | 変換の本体（binaryFile → 検査のパス → データセットごとの変換と書き込み → マニフェスト） |
| `compare.py` | Ray 版との照合 |
| `cli.py` | コマンドの入口 |

### 出力（`s3a://derived/spark` の下）

```
telemetry/imu/device=<v>/date=<d>/session=<id>/part-<連番>-<UUID>.c000.zstd.parquet
telemetry/gnss/…   frames/front/…
_manifests/<session_id>.json    ← 完了の印（Ray 版と同じ）
_quarantine/<session_id>.json   ← 変換できなかったセッションの記録
```

Ray 版との違い:

- パスのパーティション名が `session=`（Ray 版は `session_id=`）。Spark の `partitionBy` は切った列をファイルから抜くので、
  ファイルの列 `device_id` / `session_id` はそのまま残し、写しの列（`device` / `date` / `session`）で切っている
- `timestamp` 列はマイクロ秒（`TIMESTAMP(MICROS)`）。Spark はナノ秒の時刻を持てない。ナノ秒の値は `log_time_ns` 列に残る。
  端数（1 マイクロ秒未満）のある時刻が来ると、切り捨てずに変換を失敗させる
- ファイル名は Spark が付ける。1 セッション・1 データセットで 1 ファイル
- 書き込みは「古い出力を消してから追記」。クラスタでは S3A の magic committer（一時ディレクトリを経由しない S3 用の書き込み方）を
  SparkApplication の sparkConf で選ぶ。magic committer は Spark の dynamic overwrite を受け付けないので、使っていない
- マニフェストに出力ファイルごとの sha256・行数は無い（データセットごとの行数はある）

### 処理の流れ（`job.py`）

1. 未処理のセッションを探す（driver。マニフェスト / 隔離記録の「入力 sha256・変換器の版」と照合）
2. 未処理のセッションの MCAP のパスの一覧だけを `binaryFile` で読み、`persist` する（読むのは 1 回）
3. 検査のパス（`mapInArrow`、executor）: 事前チェック → メッセージの取り出し → 件数の照合 → 変換を試す。
   結果だけを driver に集め、不合格は隔離（`_quarantine`）、件数の不一致は failed（隔離しない。次回やり直す）にする。
   executor の中で例外を投げると Spark のジョブ全体が止まるので、判定は書き込みの前にここで済ませる
4. 合格したセッションのマニフェストと、全データセットの古い出力を消す（今回は無いデータセットの古いファイルを残さない）
5. データセットごとに `mapInArrow` で変換し、`partitionBy("device", "date", "session")` で追記する（シャッフルはしない。1 ファイル = 1 セッションなので、そのまま 1 セッション 1 ファイルになる）
6. セッションごとにマニフェストを書く（ここまで来て初めて「変換済み」になる）

デコードは検査の 1 回 + データセットごとの 3 回で、計 4 回になります（読み込みは 1 回）。比較のときの不利な点です。

MCAP は 1 行が 1 ファイル丸ごとなので、Arrow で Python に渡す 1 回分を 1 ファイルにしています（`spark.sql.execution.arrow.maxRecordsPerBatch=1` を変換の間だけ設定）。
既定（1 回 10000 行）のままだと、大きな MCAP が何本も一度に渡り、executor の Python のメモリが溢れます。結果の `max_files_per_batch` が 1 であることで確かめられます。

**照合は frames だけ（0.1.2 から）**: Ray 版はフェーズ 7 から telemetry（imu / gnss）を Iceberg の表に書き、
`derived/telemetry/` の Parquet は更新しません。古い Parquet と比べても意味がないので、既定で frames だけを照合します。
フェーズ 7 より前の出力どうしを比べるときは `--dataset imu --dataset gnss --dataset frames_front`。

## 実行手順

クラスタでは [docs/setup/02b-spark-convert.md](../../docs/setup/02b-spark-convert.md) の手順で動かします。

### イメージ

```bash
# リポジトリのルートで（ビルドの起点は apps/）
docker buildx build --platform linux/arm64 -f apps/spark-converter/Dockerfile -t mini-mlops-spark-converter:dev --load apps
```

ベースは `apache/spark:4.2.1-scala2.13-java21-ubuntu`。S3 用の jar（hadoop-aws 3.5.0・AWS SDK v2 2.35.4・analytics-accelerator-s3 1.3.1・spark-hadoop-cloud 4.2.1）と、
uv で入れた Python 3.12・依存・この変換器を足しています。PySpark はイメージの Spark 本体のものを使います。

### ローカルのディレクトリで試す

```bash
cd apps/spark-converter
uv run python tests/make_fixtures.py /tmp/spark-fixtures      # raw（4 セッション）と Ray 版の出力を作る（Ray 版の telemetry は使い捨ての SQLite のカタログの Iceberg に）
docker run --rm -v /tmp/spark-fixtures:/fixtures:ro -v /tmp/spark-out:/out mini-mlops-spark-converter:dev \
  bash -c 'spark-submit --master "local[2]" /opt/spark-converter/main.py convert --raw file:///fixtures/raw --out file:///out &&
           spark-submit --master "local[1]" /opt/spark-converter/main.py compare --ray file:///fixtures/ray-derived --spark file:///out'
```

`/tmp/spark-out` は、コンテナのユーザー（uid 185）が書けるようにしておきます（`mkdir -p /tmp/spark-out && chmod 777 /tmp/spark-out`）。

## 動作確認コマンド

Spark を使うテストは Java が要るので、コンテナの中で動かします。テスト用のデータ（生成器の MCAP と Ray 版の出力）はホストで作って渡します。

```bash
cd apps/spark-converter
uv run pytest tests/test_mcapio.py -q                           # ホスト（Spark なし）。期待: 4 passed
uv run python tests/make_fixtures.py /tmp/spark-fixtures         # テスト用のデータ（Ray 版の変換も動かす。1 分ほど）
cd .. && docker buildx build --platform linux/arm64 --target test -t spark-converter-test -f spark-converter/Dockerfile --load .
docker run --rm -e SPARK_CONVERTER_FIXTURES=/fixtures -v /tmp/spark-fixtures:/fixtures:ro spark-converter-test
# 期待: 16 passed
```

テスト用のデータは、正常なセッション 2 本・`/gnss` を抜いたセッション 1 本・壊れたセッション 1 本です。

## よくあるエラーと対処

| 症状 | 原因と対処 |
|---|---|
| `PySparkImportError: Pandas >= 2.2.0 must be installed` | `mapInArrow` は pandas の import を要求する。依存に pandas がある（`uv.lock`）イメージを使う |
| `AssertionError`（`pyspark/sql/pandas/types.py` の `timezone is not None`） | `to_arrow_schema` に時刻の列があるときは `timezone` が要る（`job._arrow_schema`） |
| `ClassNotFoundException: software.amazon.s3.analyticsaccelerator…` | hadoop-aws 3.5.0 は analytics-accelerator-s3 の jar も要る。Dockerfile の jar を確認 |
| `PARQUET_COLUMN_DATA_TYPE_MISMATCH`（timestamp、照合のとき） | 時刻の型の違うファイルが混ざっている（Spark の既定の INT96 で書いた古い出力など）。`--force` で作り直す |
| `RuntimeError: Your …/converter is not in the working_dir`（`make_fixtures.py`） | Ray は uv で動かすとき、作業ディレクトリがプロジェクトであることを求める。`make_fixtures.py` は変換器のディレクトリで呼んでいる |
| テストで、出力が `tmp_path` の外（`test_%E4…` のようなディレクトリ）にできる | Hadoop は URI の `%xx` を戻さずにディレクトリ名にする。日本語を含むローカルのパスは `Path.as_uri()` ではなく `file://` + そのままのパスで渡す |
| ローカルで Parquet を書き換えたら `Could not read footer` | Hadoop のローカルのファイルシステムは `.crc`（チェックサム）で書き換えを検出する。`.<名前>.crc` も消す |
| `PathOutputCommitter does not support dynamicPartitionOverwrite` | S3A の magic committer と Spark の dynamic overwrite は一緒に使えない。古い版の変換器（0.1.0。dynamic overwrite で書く）を使っている。0.1.1 以降のイメージを使う |
