# Ray Data と Apache Spark の比較（MCAP → Parquet の変換）

同じ変換（raw の MCAP → derived の Parquet）を、Ray Data 版（[apps/converter](../apps/converter/README.md)）と
Spark 版（[apps/spark-converter](../apps/spark-converter/README.md)）の 2 通りで作り、同じクラスタ・同じ入力で比べた記録です。
動かし方は [setup/02b-spark-convert.md](setup/02b-spark-convert.md)。

**なぜ比べるか**: OSS で組み切るか、マネージドサービスを使うかは、これから使ってみて決める。
Spark は EMR / Glue などのマネージドサービスと、Kubernetes の上の OSS のどちらでも同じコードで動かせそうなので、
「変換を Spark で書けるか」「書いたものをマネージドに持っていける形にできるか」を確かめる。

## 作りの違い

| 項目 | Ray Data 版 | Spark 版 |
|---|---|---|
| MCAP の読み込み | `ray.data.read_mcap`（Ray に組み込みの MCAP の読み込み） | `binaryFile`（ファイルを丸ごと 1 行として読む）+ 自前で解析（mcap ライブラリ） |
| 変換の単位 | `groupby("path").map_groups`（セッションごと） | `mapInArrow`（ファイルごと）。データセットごとに 3 回（DataFrame は 1 つのスキーマしか持てないため） |
| Parquet の書き込み | セッションごとに pyarrow で書く（ファイル名は連番 `part-00000.parquet`） | DataFrame の書き込み（`partitionBy`。古い出力を消してから追記。S3 へは S3A の magic committer で、一時ディレクトリを経由しない。ファイル名は Spark が付ける） |
| 小さなファイル（マニフェストなど） | pyarrow の S3FileSystem | Hadoop FileSystem API（Spark と同じ設定で S3 につなぐ） |
| S3 の設定の置き場 | 環境変数（`AWS_ENDPOINT_URL` など） | Spark の設定（`spark.hadoop.fs.s3a.*`）。認証は環境変数 |
| 時刻（timestamp 列） | ナノ秒 | マイクロ秒（Spark はナノ秒の時刻を持てない。ナノ秒の値は `log_time_ns` に残る） |
| パスのパーティション名 | `session_id=` | `session=`（Spark の partitionBy は切った列をファイルから抜くので、写しの列で切る） |
| 出力ファイルの sha256 | マニフェストに記録 | 記録しない（executor が直接書くので、取るには読み直しが要る）。代わりに Ray 版との照合で中身を確かめる |
| コードの行数（変換の本体） | `pipeline.py` 229 行（ほかのモジュールは両方で共用） | 新しく 791 行（`job.py` 262 行、Hadoop FileSystem のラッパ・照合・記録など）。判定や列の作り方は Ray 版の関数を使い回し |
| 1 ファイルの上限 | なし（ストリームで読む） | 2GB（`binaryFile` の 1 行の上限）。大きな MCAP では別の読み方が必要 |

## 運用の違い

| 項目 | Ray Data 版 | Spark 版 |
|---|---|---|
| 入れる部品 | KubeRay operator | Kubeflow Spark Operator（controller + webhook） |
| Kueue との連携 | `ray.io/rayjob`（正式） | `sparkoperator.k8s.io/sparkapplication`（0.20.7 では Alpha。機能フラグが必要） |
| 未処理が 0 件のとき | discover ステップで判定し、Ray クラスタを立てない | SparkApplication を立ち上げてから、何もせずに終わる（判定を driver の中で行うため） |
| イメージの大きさ（展開後、arm64） | 2.42GB（Ray 公式イメージ + 依存） | 2.83GB（Spark 公式イメージ約 1GB + S3 用の jar 約 0.7GB + Python 3.12 と依存） |
| つまずいた点 | 既定の groupby（ハッシュ方式）が小さなワーカーでメモリ不足 | S3 用の jar の組（hadoop-aws・AWS SDK・analytics-accelerator）を Hadoop の版に合わせる必要。時刻の既定の形式（INT96）。mapInArrow に pandas が必要。クラスタで: executor の OOMKilled（JVM の外の枠 512m では足りず 1024m に）、既定の書き込み方（一時ディレクトリ → コピー）で書く量が 2 倍になり SeaweedFS の volume の枠が尽きた（S3A の magic committer に替えた。dynamic overwrite は使えなくなる） |

## 測った値

手元（Mac、Docker、local モード）: テスト用の 3 セッション（3〜4 秒）の変換が、JVM の起動込みで約 13 秒。
同じ入力で Ray 版と照合して、8 組すべて一致。

（フェーズ 7 から Ray 版の telemetry は Iceberg の表になったので、spark-converter 0.1.2 以降の照合は frames だけ。下のクラスタの値はその前の 0.1.1 のもの）

クラスタ（手順書 02b の手順 8 で記録。116 セッション。2026-11-29、Spark 版は 0.1.1・Ray 版は force=true で全セッションを作り直し）:

| 項目 | Ray Data 版 | Spark 版 |
|---|---|---|
| 全セッションの変換（Kueue の受け入れから完了まで） | 3 分 59 秒（RayJob の開始 → 完了）。うち Ray クラスタの起動 約 1 分 12 秒、変換 2 分 40 秒 | 3 分 48 秒（SparkApplication の開始 → COMPLETED）。内訳は未取得（driver のログが消えた後だった） |
| ワークフロー全体 | 4 分 37 秒（discover 3 秒、変換のステップ 3 分 58 秒、検証 13 秒） | 5 分 14 秒（変換のステップ 4 分 06 秒、Ray 版との照合 49 秒） |
| Kueue で待った時間 | 0 秒 | 0 秒（どちらも Workload の作成と同時に受け入れ。ほかのジョブなし） |
| 未処理 0 件のときの所要時間 | discover で判定し、Ray クラスタを立てない | 50 秒（driver と executor 2 つが立ち上がって、何もせずに終わる） |
| Pod のメモリ（kubectl top で見えた最大） | head 1643Mi、worker 1111Mi / 1231Mi | driver 420Mi（未処理 0 件のとき）。executor は短くて取れず。照合（local[1]）905Mi |
| Kueue の枠に数えられた量（requests の合計） | Ray: 1.6 CPU / 4.75Gi | driver + executor 2: 1.5 CPU / 4.63Gi |
| 出力の大きさ telemetry（imu + gnss） | 232 ファイル / 51.1MB | Parquet 232 + `_SUCCESS` 2 + ディレクトリの印（0 バイト）/ 38.5MB |
| 出力の大きさ frames | 116 ファイル / 629MB | 116 + `_SUCCESS` 1 + ディレクトリの印 / 285MB |
| 照合 | — | 348 組（116 セッション × 3 データセット）すべて一致 |

読み方:

- **変換の時間はほぼ同じ**（4 分弱）。Spark 版は MCAP のデコードが 4 回（検査 + データセットごとに 3 回）で、Ray 版は 1 回だが、
  この規模ではクラスタの起動（Ray 版で約 1 分）などの固定の時間が大きく、差が出なかった。データが増えると、デコードの回数の差が効いてくるはず（未確認）

- **frames が半分以下になる**: Ray 版は「JPEG は圧縮済み」として `jpeg` 列を圧縮しないが、Spark 版は全列を zstd で圧縮する。
  この環境の合成の JPEG は zstd でさらに半分以下になった（中身は照合で一致）。Ray 版の前提が、このデータでは当てはまらなかったことになる
- **row group（Parquet の中のまとまり）**: Ray 版の frames は 64 フレームごと（一部のフレームだけ読むとき、この単位で読み飛ばせる）。
  Spark 版は制御していない（既定は 128MB ごとで、1 セッションのファイルは 2〜3MB なので 1 つにまとまる）。揃えるなら `parquet.block.size` か書き方の工夫が要る
- **0 バイトのオブジェクト**: `…/date=…/` のような、`/` で終わる 0 バイトのオブジェクトは、S3A が「ディレクトリの印」として作るもの
  （中のファイルを消したとき、親のディレクトリが消えないように置く）。Parquet を読む側（Spark・DuckDB・pyarrow）は無視するので害はない。
  ファイルの数を数えるときは `grep '\.parquet$'` で絞る
- **telemetry が小さい**: どちらも zstd。差の理由は調べていない（辞書圧縮・エンコードの既定の違いと推測。中身は照合で一致）

## マネージドサービスへ持っていくとき

Spark 版は、環境ごとに変わるものを Spark の設定（SparkApplication の `sparkConf` と引数）に寄せてあります。
コード（`apps/spark-converter`）は変えずに、次の表の「この環境」の列を、それぞれの列に置き換えれば動く想定です（AWS では動かしていない）。

| 項目 | この環境（Spark Operator） | EMR on EKS | EMR Serverless | Glue（Spark ジョブ） |
|---|---|---|---|---|
| ジョブの投げ方 | SparkApplication（Argo から作る） | StartJobRun（`sparkSubmitParameters`） | StartJobRun（`sparkSubmit`） | StartJobRun（ジョブの定義） |
| 入口 | `local:///opt/spark-converter/main.py` + 引数 | 同じ（自前のイメージを使う） | 同じ（自前のイメージを使う） | S3 に置いたスクリプト + 依存の zip / wheel（イメージは使えない） |
| S3 の URI | `s3a://raw`・`s3a://derived/spark` | `s3://…`（EMRFS）または `s3a://…` | 同左 | 同左 |
| S3 の接続先・パス形式 | `spark.hadoop.fs.s3a.endpoint` など | 不要（AWS の S3） | 不要 | 不要 |
| 認証 | 環境変数（Secret） | IAM ロール（ジョブの実行ロール） | IAM ロール | IAM ロール |
| S3 用の jar | イメージに入れる | EMR に入っている | EMR に入っている | Glue に入っている |
| S3 への書き込み方（committer） | S3A の magic committer（sparkConf） | EMRFS の S3 用 committer（既定で有効） | 同左 | Glue の既定 |
| キュー・枠 | Kueue（data-processing） | 仮想クラスタ + Kubernetes の仕組み | アプリケーションの上限 | ジョブの DPU の上限 |
| executor の数 | 固定（動的割り当てなし。Kueue の制限） | 動的割り当ても使える | 自動 | 自動（Auto Scaling） |
| 変わらないもの | 変換のコード、出力の形式、マニフェストによる冪等性、Ray 版との照合 | | | |

Glue だけはコンテナのイメージを使えないので、依存（mcap・protobuf・変換器のライブラリ）を wheel にして渡す形になり、手間が増えます。
