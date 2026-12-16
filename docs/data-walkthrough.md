# コードとデータの流れの解説（MCAP は最後にどうなるか）

1 つの MCAP が、どのコードを通って、どんなデータになるかを、実際のデータの中身を見せながらたどる解説です。
構成図は [architecture.md](architecture.md)、用語は [glossary.md](glossary.md)、各フェーズの手順は [setup/](setup/) を参照してください。

下の値は、合成データの 1 セッション（`dev-033-20261104T100624Z`、夜・雨、60 秒）を、
converter と indexer に通して得たものです（末尾の「手元で試す」と同じ手順）。

## 1. 全体の地図

```
mcap-generator ──アップロード──▶ s3://raw/  （生の MCAP。正本で、変更しない）
 合成データを作る                    │
                                    ▼  pipelines/mcap-convert.yaml
                                 converter（Ray Data）  … 比較用に spark-converter
                                    │
               ┌────────────────────┼─────────────────────┐
               ▼                    ▼                     ▼
       frames（Parquet）    telemetry（Iceberg の表）  manifest.json
                                    └─▶ Trino / PyIceberg で SQL
  indexer（GOP 索引・タグ・DuckDB で選別）    pipelines/build-video-index.yaml
               ├─▶ dataset-builder（curated/ に学習用データ）
               ├─▶ embedder（SigLIP で埋め込み → LanceDB で検索）
               ▼
  trainer（PyTorch CPU で分散学習 → MLflow に記録）
```

- `apps/` … 処理の中身。どのアプリも「CLI + 小さなモジュール」の形
- `pipelines/` … その CLI を、どの順番・どの Pod で動かすか（Argo Workflows の WorkflowTemplate）
- `platform/` … 土台の部品（SeaweedFS、Ray、Kueue、Polaris、Trino など）を Helmfile で入れる設定

### どのアプリにも共通する作り

| ファイル | 役目 |
|---|---|
| `cli.py` | 入口。コマンドの引数を受け取って、本体の関数を呼ぶだけ |
| `config.py` / `settings.py` | 環境変数（S3 の接続先など）を読んで設定にまとめる。接続先はここに渡す値で差し替える |
| `storage.py` | S3 の読み書き。ほかのモジュールは S3 を直接触らない |
| 本体 | converter なら `pipeline.py`、trainer なら `engine.py` など |
| `tests/` | S3 の代わりにローカルのディレクトリ、カタログの代わりに SQLite を使って動かす |

## 2. Before: raw に置かれるもの

```
raw/device=dev-033/date=2026-11-04/session_id=dev-033-20261104T100624Z/
├── dev-033-20261104T100624Z.mcap   5,787,578 バイト（チャンクを zstd で圧縮）
├── metadata.json                   送り状（トピックごとの件数・sha256・条件）
└── ground_truth.parquet            正解値（生成器が作る。動画 1 フレーム 1 行、600 行）
```

MCAP は、トピックごとのメッセージを時刻順に混ぜて詰めたファイルです。各メッセージの中身は protobuf のバイト列で、
型の定義（スキーマ）も MCAP の中に入っています。

| トピック | 件数 | 中身 |
|---|---|---|
| `/camera/front/image_compressed` | 300（5Hz） | JPEG 1 枚 |
| `/camera/front/compressed_video` | 600（10Hz） | H.265 の動画。1 秒（10 フレーム）で 1 GOP |
| `/imu` | 6,000（100Hz） | 姿勢・角速度・加速度 |
| `/gnss` | 600（10Hz） | 緯度・経度・高度 |
| `/navigation/route` | 1 | 経路の点の列 |

MCAP の中は、こう並んでいます（行指向。届いた順に後ろへ積む）:

| topic | log_time（ns） | data |
|---|---|---|
| /camera/front/image_compressed | 1793786784000000000 | JPEG を含む protobuf（約 18KB） |
| /imu | 1793786784000000000 | protobuf（約 90 バイト） |
| /gnss | 1793786784000000000 | protobuf（約 120 バイト） |
| /imu | 1793786784010000000 | 10ms 後（100Hz） |
| … | | |

`metadata.json`（抜粋）。件数と sha256 は、あとで検査・照合に使います。

```json
"conditions": { "time_of_day": "night", "weather": "rain", ... },
"topics": [ { "topic": "/imu", "rate_hz": 100, "message_count": 6000 }, ... ],
"file": { "size_bytes": 5787578, "sha256": "fd17f103…" }
```

### metadata.json は誰が作るか

raw の `metadata.json` は、**合成データの生成器（apps/mcap-generator）が MCAP と同時に書き出します**
（[writer.py](../apps/mcap-generator/src/mcap_generator/writer.py) の `_build_metadata`）。
MCAP を書き終えてから、その sha256・サイズ、トピックごとの実際の件数、生成に使った条件（時間帯・天候・物体の数）を記録します。

| 段階 | 誰が | metadata.json に対して何をするか |
|---|---|---|
| 作る | mcap-generator | MCAP と同時に書き出す |
| 確かめる | [scripts/validate-mcap.sh](../scripts/README.md) | MCAP の sha256・サイズ、`mcap info` の件数が metadata.json と一致するか |
| 置く | [scripts/upload-raw.sh](../scripts/README.md) | 内容から置き場所（`device=…/date=…/session_id=…`）を決め、**最後に**アップロードする。「metadata.json があれば、そのセッションは揃っている」という印になる |
| 使う | converter、indexer | 変換対象の一覧、事前の検査、件数の照合、タグ（時間帯・天候）の元 |

生成器を通らない MCAP を取り込むときは、MCAP から metadata.json を作る道具が別に要ります（このリポジトリにはまだない）。

- MCAP から読み取れる項目（sha256、サイズ、トピックごとの件数、開始・終了時刻）は、`mcap info` などで機械的に作れる
- `conditions`（時間帯・天候など）は MCAP からは分からない。生成器だから知っている正解の値なので、人が付けるか、
  別の推定（例えば画像の埋め込み検索）で補う必要がある

なお、Iceberg の `metadata.json`（`derived/iceberg/…/metadata/00002-….metadata.json`）は別物です。
表にコミットするたびに PyIceberg や Trino が自動で書くもので、人が用意するものではありません（「8. Iceberg のテーブル形式」）。

## 3. converter の処理の流れ

Argo が Pod の中で、次の 3 つのコマンドを順に動かします。

### ① discover（`discover.py`）: 何を変換するか決める

1. `list_raw_sessions` が raw の `metadata.json` を一覧にし、`layout.session_ref_from_metadata` が 1 セッション分の名札（`SessionRef`）を作る
   ```
   SessionRef(device_id='dev-033', date='2026-11-04', session_id='dev-033-20261104T100624Z',
              mcap_key='device=dev-033/…/dev-033-20261104T100624Z.mcap',
              expected={'/imu': 6000, '/gnss': 600, ...})
   ```
2. `find_pending` が derived の `_manifests/<session_id>.json` を見る。同じ変換器のバージョンで変換済みなら飛ばす（冪等）
3. 未処理が 0 件なら、ここで終わる（Ray クラスタを立てない）

### ② convert（`pipeline.py` の `run_convert`）: 変換の本体

1. `lake.ensure_tables` … Iceberg の表 `telemetry.imu` / `telemetry.gnss` が無ければ作る
2. `_preflight_all` … ファイルの大きさ・sha256・件数・スキーマを検査する（`preflight.py`）。不合格は `_quarantine/` に記録して外す
3. `_convert_all` … `ray.data.read_mcap` で読み、`groupby("path").map_groups(_convert_group)` で 1 セッション = 1 タスクにしてワーカーに配る。
   各タスクは `session.convert_session` を実行する:
   - `decode.message_class` … MCAP に入っているスキーマから型を作り、protobuf をデコード
   - `transform.py` … 入れ子を平らにして、データセットごとの表（Arrow）にする
   - frames は `writer.write_dataset` で Parquet に書く。imu / gnss は `lake.write_data_file` でファイルを置くだけ（コミットしない）
   - まとめて読むのに失敗したら `_retry_one_by_one` で 1 つずつ読み直し、壊れたファイルを特定する
4. `_commit_and_finish` … driver が結果を集め、`lake.commit_sessions` で表ごとに 1 回だけコミットし、`session.finish_session` で manifest を書く

ポイント:

- **書くのはワーカー、確定は driver**。タスクごとにコミットすると衝突が増えるので、コミットは 1 か所にまとめる
- **失敗を 2 種類に分ける**。データが壊れているなら隔離、それ以外は failed（`_is_data_error`）。壊れたデータはやり直しても直らないため

### ③ validate（`validate.py`）: 答え合わせ

metadata.json の件数と、出力の行数をセッションごとに比べます。frames は DuckDB で Parquet を、telemetry は `lake.count_by_session` で Iceberg の表を数えます。

### デコードと表への変換（before → after）

`/imu` の 1 件（protobuf のバイト列）をデコードすると:

```
timestamp { seconds: 1793786784 }
frame_id: "imu"
orientation { z: … w: … }                                  ← 姿勢（クォータニオン）
angular_velocity { x: … y: … z: … }                         ← 角速度 [rad/s]
linear_acceleration { x: … y: -0.361 z: 9.853 }             ← 加速度（z ≒ 重力）
```

`transform.imu_table` で、入れ子を平らな列にし、どのセッションのデータか分かる列を付けます（1 メッセージ = 1 行）:

| device_id | session_id | timestamp | log_time_ns | frame_id | orientation_x | … | linear_acceleration_y | linear_acceleration_z |
|---|---|---|---|---|---|---|---|---|
| dev-033 | dev-033-…100624Z | 2026-11-04 10:06:24.00 UTC | 1793786784000000000 | imu | … | | -0.3613 | 9.8532 |
| dev-033 | dev-033-…100624Z | 2026-11-04 10:06:24.01 UTC | 1793786784010000000 | imu | … | | -0.3958 | 9.8138 |

時刻は 2 種類持ちます。`timestamp` はセンサーが付けた時刻、`log_time_ns` は MCAP に記録された時刻（トピックの間で並べる基準）です。

## 4. After: どこに、何になるか

```
s3://derived/
├── frames/front/device=…/date=…/session_id=…/part-00000.parquet  ← JPEG（converter）
├── iceberg/telemetry/imu/   … Iceberg の表                      ← IMU（converter）
├── iceberg/telemetry/gnss/  … Iceberg の表                      ← GNSS（converter）
├── _manifests/<session_id>.json                                 ← 変換の記録（converter）
├── index/gops/device=…/date=…/<session_id>.parquet              ← 動画の目次（indexer build-index）
├── index/routes/device=…/date=…/<session_id>.parquet            ← 経路（indexer build-index）
└── tags/segments.parquet                                        ← 10 秒ごとのタグ（indexer tag）
s3://curated/<名前>/v<N>/                                         ← 選別した学習用データ（indexer select / dataset-builder）
s3://vectors/                                                    ← 埋め込み（embedder、LanceDB）
s3://mlflow/                                                     ← 学習の成果物（trainer、MLflow）
```

### imu → Iceberg の表 `telemetry.imu`

6,000 行 × 15 列（上の表）。Parquet で約 509KB。
ファイルは `iceberg/telemetry/imu/data/session_id=…/<uuid>.parquet` に置かれますが、表の中身として数えられるのは、
コミットで目録に載ったものだけです（下の「Iceberg のテーブル形式」）。

### gnss → Iceberg の表 `telemetry.gnss`

600 行 × 10 列、約 21KB。誤差の行列はリストのまま 1 列、列挙型は数値になります。

```
latitude 35.639994  longitude 139.640009  altitude 40.35
position_covariance [0.25, 0, 0, 0, 0.25, 0, 0, 0, 1]   position_covariance_type 2（DIAGONAL_KNOWN）
```

### JPEG → frames の Parquet

300 行、約 5.47MB。JPEG は展開せず、バイト列のまま 1 列に入れます（幅・高さはヘッダだけ読んで取る）。

| frame_index | timestamp | format | width | height | jpeg |
|---|---|---|---|---|---|
| 0 | 10:06:24.0 UTC | jpeg | 640 | 360 | 17,807 バイト |
| 1 | 10:06:24.2 UTC | jpeg | 640 | 360 | 18,148 バイト |

### H.265 の動画 → コピーしない。目次（GOP 索引）だけ作る

動画は derived に移さず、「MCAP の何バイト目から何バイトに、どの 1 秒が入っているか」を記録します（60 行 = 60 GOP）。

| segment_id | gop_index | log_time_ns | end_time_ns | frames | chunk_offset | chunk_length |
|---|---|---|---|---|---|---|
| …100624Z_000 | 0 | 1793786784000000000 | 1793786784990000000 | 10 | 1,521 | 95,723 |
| …100624Z_000 | 1 | 1793786785000000000 | 1793786785990000000 | 10 | 99,304 | 93,225 |

索引を作るときは MCAP の末尾の summary だけを読みます。2 セッション（合計 10.5MB）で、読んだのは 200KB（1.9%）でした。
学習で動画が必要なときは、この範囲だけを Range GET で取り出してデコードします。

### 経路 → `index/routes`

```
seq 0: 35.64000022, 139.64000019
seq 1: 35.64003457, 139.64003588 …
```

経路ラスタ（apps/navi-raster）の描画に使います。

### 正解値 → `tags/segments.parquet`（10 秒 = 1 セグメント）

フレームごとの正解値を、10 秒（100 フレーム）ごとに集計してタグを付けます。

| segment_id | time_of_day | weather | small_objects_near_max | large_objects_ahead_any | tags |
|---|---|---|---|---|---|
| dev-033-20261104T100624Z_000 | night | rain | 0 | false | [night, rain] |
| dev-033-20261104T100624Z_001 | night | rain | 1 以上 | false | [night, rain, small_objects] |
| dev-033-20261104T012110Z_000（別セッション） | day | clear | | true | [day, clear, large_object_ahead] |

### 選別 → `curated/night-rain/v1/`

`indexer/src/indexer/sql/night_rain.sql`（`WHERE time_of_day = 'night' AND weather = 'rain'`）で選ぶと、
12 セグメント中 6 つ、60 GOP、各 GOP の先頭フレームで 60 サンプル、シャード 2 つになりました。
シャードの 1 行は画素ではなく「取り出し方 + ラベル」です:

```
segment_id=…100624Z_000  gop_index=0  frame_in_gop=0
mcap_uri=s3://raw/…/dev-033-20261104T100624Z.mcap  chunk_offset=1521  chunk_length=95723
route_uri=s3://derived/index/routes/…parquet
time_of_day=night  weather=rain  small_objects_near=0  large_objects_ahead=0
```

`manifest.json` には、選んだ SQL そのもの・件数・`content_hash` を記録します。

### その先

| 行き先 | 1 行の中身 | 作るもの |
|---|---|---|
| `s3://vectors/`（LanceDB） | segment_id、gop_index、mcap_uri + chunk_offset、vector（float32 の固定長）、model / revision、time_of_day / weather | embedder |
| `s3://mlflow/` | エポックごとのメトリクス、混同行列の画像、学習済みモデル（パラメータ・メトリクスの記録は MLflow のデータベース） | trainer |

### まとめ: 1 つの MCAP がどう分かれるか

| MCAP の中身 | Before | After | 置き場 |
|---|---|---|---|
| IMU 6,000 件 | protobuf のバイト列 | 15 列の表（SQL で読める） | Iceberg `telemetry.imu` |
| GNSS 600 件 | protobuf | 10 列の表 | Iceberg `telemetry.gnss` |
| JPEG 300 枚 | protobuf の中の JPEG | 1 フレーム 1 行の Parquet | `derived/frames/front/` |
| H.265 600 フレーム | MCAP の中 | 移さない。GOP ごとの参照位置 60 行 | `derived/index/gops/` |
| 経路 1 件 | protobuf | 点の列 | `derived/index/routes/` |
| 正解値 600 行 | ground_truth.parquet | 10 秒ごとのタグ 6 行 | `derived/tags/` |
| （全体） | — | 条件で選んだサンプル一覧（参照 + ラベル） | `curated/<名前>/v<N>/` |
| （全体） | — | 埋め込み、学習済みモデル | `vectors/`、`mlflow/` |

raw の MCAP は消さずに残します。動画は MCAP を正本として索引から直接読み、変換は manifest を見て何度でもやり直せます。

## 5. 何が S3 にあり、何がデータベースにあるか

データ本体（上の After のすべてと raw）は S3 互換ストレージ（SeaweedFS）にあります。
コードは同じで、置き場は環境変数（`RAW_URI`、`DERIVED_URI`、`CURATED_URI` など）で変わります。

管理用の小さな情報だけは、データベースにあります（ファイルは Longhorn のボリュームの上）:

| 何か | 置き場 | 中身 | 失うと |
|---|---|---|---|
| Iceberg のカタログ（Polaris） | PostgreSQL（Namespace lakehouse） | 「表の今の版はどの metadata.json か」と権限 | S3 のファイルは残るが、どれが今の版か分からず、表として読めない |
| MLflow の記録 | SQLite（`/mlflow/mlflow.db`、PVC `mlflow-db`） | 実験・run、パラメータ、メトリクス、モデルの登録とエイリアス | モデルのファイルは `s3://mlflow` に残るが、記録と登録が分からなくなる |

## 6. データレイクとは

データレイクは、**あらゆる種類のデータを、元の形のまま、安いストレージに 1 か所に貯めておく場所**です。
使い方（スキーマ）は、貯めるときではなく読むときに決めます。

| 特徴 | 意味 | このリポジトリでは |
|---|---|---|
| 元の形のまま貯める | 加工前のデータも捨てずに置く | `s3://raw/` の MCAP を正本として残す |
| 種類を問わない | 表（構造化）、JSON（半構造化）、画像・動画（非構造化）を同じ場所に置く | MCAP、JSON、Parquet、JPEG、H.265、LanceDB がすべて S3 にある |
| 読むときに形を決める（schema-on-read） | 貯めるときに表の形を決めなくてよい。使う側が必要な形に変換する | converter が MCAP を、用途に合わせて Parquet や Iceberg の表にする |
| 保存と計算が分かれている | データはオブジェクトストレージに置き、処理するエンジンは別に用意して、必要なときだけ動かす | 保存は SeaweedFS。読み書きするのは Ray、Spark、Trino、DuckDB とそれぞれ別 |
| 安く、大きくできる | 容量あたりの単価が安いオブジェクトストレージを使う | S3 互換ストレージ |

### 似た言葉との違い

| | データレイク | データウェアハウス | レイクハウス |
|---|---|---|---|
| 置くもの | 何でも、元の形で | 整えた表だけ | 何でも。ただし表として使う部分は表の形式で管理する |
| 形を決めるとき | 読むとき | 入れるとき（schema-on-write） | 表の部分は入れるとき |
| 保存の場所 | オブジェクトストレージ | DB 製品の中（保存と計算が一体のことが多い） | オブジェクトストレージ |
| 更新の安全さ（トランザクション） | 基本なし（ファイルを置くだけ） | ある | テーブル形式（Iceberg など）で持たせる |

このリポジトリは、**データレイクを土台に、telemetry の部分だけレイクハウスにした**形です。

- `raw / derived / curated` の 3 ゾーンを持つ S3 の全体が、データレイク
- その中の `derived/iceberg/` に、Iceberg の表とカタログ（Polaris）を足した部分が、レイクハウス。
  「書きかけが見えない」「過去の版を読める」は、ここで足された性質（「8. Iceberg のテーブル形式」）

データレイクは「貯める場所（S3 の上のデータ）」を指します。Trino や DuckDB はそれを読むためのエンジンで、データレイクそのものではありません。
アプリのための DB（RDB）はデータレイクの外に置き、データレイクから必要な分だけ写して使う関係になります。

### データの沼にしないために

元の形で何でも置けるぶん、「何がどこにあり、どこから作られ、今も正しいのか」が分からなくなりやすく、
そうなったデータレイクは「データの沼（data swamp）」と呼ばれます。このリポジトリでは次の仕組みで防いでいます。

| 防ぐ仕組み | 内容 |
|---|---|
| 置き場所の決まり | パーティションの決まったパス（`device=…/date=…/session_id=…`） |
| 系譜の記録 | `_manifests/` に、入力の sha256・変換器のバージョン・出力を記録する |
| 検証 | validate で、入力と出力の件数を照合する |
| 表の管理 | Iceberg のカタログで、表の定義と版を管理する |

## 7. 列指向と行指向

Parquet は列指向です。正確には「行をある程度のまとまり（row group）に区切り、その中を列ごとに並べる」形です。

```
part.parquet
├── row group 0（先頭の N 行）
│   ├── session_id の列: dev-033…, dev-033…, …
│   ├── timestamp の列:  10:06:24.00, 10:06:24.01, …
│   └── linear_acceleration_z の列: 9.853, 9.813, …
├── row group 1（次の N 行）…
└── footer（各列が何バイト目にあるか、各列の最小値・最大値）
```

- **要る列だけ読める** … validate の件数は `session_id` の列だけ読む（`lake.count_by_session` の `selected_fields`）
- **よく縮む** … 同じ値・似た値が続くので圧縮が効く
- **読み飛ばせる** … footer の最小値・最大値で、条件に合わない row group を開かずに済む。frames は 64 フレームごとに row group を区切っている

このリポジトリに出てくる形式:

| 形式 | 並び方 | 使っている所 |
|---|---|---|
| Parquet | 列指向（row group ごと） | frames、Iceberg の data/、index、tags、curated |
| Arrow（メモリの上） | 列指向 | 変換中の表（`pa.Table`） |
| Lance（LanceDB） | 列指向 | `s3://vectors` |
| MCAP | 行指向（メッセージを時刻順に積む。チャンクで圧縮） | raw の正本 |
| Avro | 行指向 | Iceberg の manifest list / manifest |
| PostgreSQL / SQLite | 行指向 | Polaris のカタログ、MLflow の記録 |
| JSON | 表ではない（1 つの文書） | metadata.json、_manifests、Iceberg の metadata.json |
| JPEG / H.265 | 表ではない（画像・動画の符号） | Parquet の 1 列や MCAP のメッセージの中身 |

書きながら記録する側（MCAP）は行指向が向き、後から少ない列を大量の行にわたって集計・選別する側（Parquet）は列指向が向きます。
converter の仕事は、行指向の MCAP を列指向の Parquet に並べ替えることです。

## 8. Iceberg のテーブル形式

Iceberg は「Parquet ファイルの山のうち、どれが今の表の中身か」をファイルで管理する決まりごとです。
データそのものは Parquet で、その上に目次が何段か重なっています。

```
① カタログ          「telemetry.gnss の今の版はこれ」という指し先 1 つ
      │
      ▼
② metadata.json     表の定義（列・パーティション）と、スナップショット（版）の一覧
      │ current-snapshot-id
      ▼
③ manifest list     （snap-….avro）この版を作っている manifest の一覧
      │
      ▼
④ manifest          （…-m0.avro）データファイルの一覧と、ファイルごとの統計
      │
      ▼
⑤ data files        （….parquet）中身（列指向）
```

### ① カタログ

カタログの中身は、実質「表の名前 → 今の metadata.json」の対応だけです（テストでは SQLite、クラスタでは Polaris）:

```
telemetry gnss -> 00002-fa157754….metadata.json   (prev 00001-c95eed6e….metadata.json)
```

**コミットとは、この指し先を新しい metadata.json に付け替えること**です。
「今の指し先が自分の知っている版のままなら書き換える」という条件付きで行うので、別の書き手が先に書き換えていたら失敗します。
PyIceberg はそのとき表を読み直して自動でやり直します（`commit.retry.num-retries`）。

### ② metadata.json

```
format-version: 2
schema: 1 device_id string, 2 session_id string, 3 timestamp timestamptz, 4 log_time_ns long,
        5 frame_id string, 6 latitude double, … 10 position_covariance_type int
partition-spec: identity(device_id), day(timestamp) → timestamp_day
current-snapshot-id: 4148935486253663028
snapshots: [{ operation: append, added-records: 1200, total-data-files: 2, manifest-list: snap-4148….avro }]
```

- **列には番号が付いている**（latitude = 6）。列名の変更や列の追加をしても、古いファイルを番号でたどれる
- **パーティションは列からの計算式**（`day(timestamp)`）。読む側は「timestamp が 11 月 4 日」と書くだけで、その日のファイルだけが読まれる
- **スナップショット（過去の版）が残る**。過去の時点の表を読める（タイムトラベル）。保守の `expire_snapshots` は古い版を消す
- metadata.json は毎回新しいファイルとして書き、古いものは書き換えない（`00000` 表の作成 → `00001` パーティションの追加 → `00002` データの追加）

### ③ manifest list と ④ manifest

```
manifest list:  02e6ade3…-m0.avro  added_files 2  added_rows 1200

manifest:
  ADDED  gnss/data/session_id=…012110Z/cda0aee8….parquet  partition [dev-033, 20761]  600 行  21,859 バイト
         latitude の最小 35.639022 / 最大 35.640007
  ADDED  gnss/data/session_id=…100624Z/706b38dd….parquet  partition [dev-033, 20761]  600 行  21,366 バイト
         latitude の最小 35.639994 / 最大 35.641398
```

- `20761` は 1970-01-01 からの日数（= 2026-11-04）
- ファイルごとに列の最小値・最大値がある。例えば `WHERE latitude > 35.6405` なら、Trino は 1 つ目のファイルを開かずに済む
- S3 の一覧（ファイルが多いと遅い）を使わず、目録だけで読むファイルが決まる

### ⑤ data files

**表の中身かどうかは、置き場所ではなく目録に載っているかで決まります。**

- 変換の途中で落ちて目録に載らなかったファイルは、S3 にあっても表に現れない（孤立ファイル。`remove_orphan_files` で消す）
- 行の削除は、ファイルを書き換えずに次の版の目録から外すだけで済む。converter の「セッションの行を消して新しいファイルを足す」は、これを 1 回のコミットで行う

### なぜこの仕組みか

S3 には「複数のファイルをまとめて一度に置き換える」機能がありません。そこで、新しいファイル（データ → 目録 → metadata.json）を
すべて別の名前で書いてから、最後にカタログの指し先を 1 つだけ付け替えます。
読む側には「付け替えの前の版」か「後の版」のどちらかしか見えず、書きかけの状態は見えません。

### カタログに RDB は必須か

必須ではありません。Iceberg に要るのは「指し先を条件付きで付け替えられるカタログ」だけで、用意の仕方は選べます。

| カタログ | 自分で RDB を持つか | 備考 |
|---|---|---|
| クラウドのマネージドなカタログ | 持たない | 提供側が管理する |
| REST カタログ（この環境の Apache Polaris） | 持つ | Polaris の保存先は PostgreSQL（MySQL / MariaDB には対応していない） |
| JDBC カタログ（Iceberg に付属） | 持つ | JDBC でつながる DB（PostgreSQL・MySQL など） |
| Hive Metastore | 持つ | 裏に MySQL / PostgreSQL などが要る |
| SQLite（PyIceberg の SqlCatalog） | ファイル 1 つ | このリポジトリのテストで使用。複数の書き手には向かない |

この環境で PostgreSQL を使っているのは、カタログに Polaris を選んだためで、Iceberg の都合ではありません。

### Parquet との関係と、ほかのテーブル形式

Parquet は「1 つのファイルの中身の形式」、Iceberg は「たくさんの Parquet ファイルを束ねて 1 つの表にする決まり」で、層が違います。
このように「データレイクのファイルの束を、データベースの表のように安全に扱えるようにする層」を
**テーブル形式（オープンテーブルフォーマット）** と呼び、Iceberg はその 1 つです。

```
テーブル形式（Iceberg など） … どのファイルが表に含まれるか、スキーマ、スナップショット
   └─ ファイル形式（Parquet）  … 1 ファイルの中の列の並べ方、圧縮、統計
```

Parquet だけでも読めますが、次のことは自分で作る必要があります（このリポジトリの frames では、マニフェストと `_delete_stale` で自作している）。

- 書きかけのファイルを読ませない仕組み（原子的なコミット）
- 古いファイルの片付け
- 列の追加・名前変更への対応（Iceberg は Parquet の各列に「フィールド ID」を書き込み、名前ではなく ID で対応させる）

同じ役割の主なテーブル形式:

| 名前 | 発祥 | ライセンス | 特徴 |
|---|---|---|---|
| **Apache Iceberg**（このリポジトリで使用） | Netflix（米） | Apache 2.0 | 特定のエンジンに依存しない。カタログの決まり（REST）もある。読み書きできるエンジンが最も幅広い |
| **Delta Lake** | Databricks（米）、現在は Linux Foundation | Apache 2.0 | Spark との相性が良い。`_delta_log/` に変更履歴を JSON で積み上げる |
| **Apache Hudi** | Uber（米） | Apache 2.0 | 頻繁な更新・upsert や、増分の取り込みに強い |
| **Apache Paimon** | Alibaba（中国）、元は Flink Table Store | Apache 2.0 | ストリーミング（Flink）向け |

少し違う系統:

| 名前 | 発祥 | 特徴 |
|---|---|---|
| **Hive テーブル**（昔ながらの方式） | Facebook（米） | 「ディレクトリ = パーティション」。ファイル一覧はその都度ディレクトリを列挙する。原子的なコミットが無い（Iceberg などは、この弱点を解くために生まれた） |
| **Lance**（このリポジトリで使用） | LanceDB（米） | ファイル形式と表の形式を兼ねる。ベクトル検索・ランダムアクセスに強い |
| **DuckLake** | DuckDB Labs（オランダ） | 2025 年に登場。メタデータをファイルではなく SQL データベースに持つ |

形式どうしのメタデータを変換する **Apache XTable** もあり、「Iceberg で書いて Delta Lake として読む」こともできます。

このリポジトリでの使い分け:

| データ | 形式 |
|---|---|
| telemetry（imu / gnss） | Iceberg（Parquet のファイル + Iceberg の目録） |
| frames・索引・タグ | 素の Parquet（テーブル形式なし。DuckDB で直接読む。完了の印はマニフェスト） |
| 埋め込み | Lance（LanceDB） |

Iceberg にしたのは、Ray（PyIceberg）・Trino・Spark・DuckDB など多くのエンジンから読み書きでき、
カタログも REST の決まりで差し替えられるためです。Delta Lake は Spark 中心の環境なら有力な選択肢です。

## 9. 部品の役割（S3・Iceberg・Polaris・Trino・PyIceberg・DuckDB）

Iceberg の表を読むにはカタログ（ここでは Apache Polaris）が要りますが、**データ本体は Polaris を通りません**。
Polaris が答えるのは「表の今の版はどこか」だけで、Trino や PyIceberg は S3 の Parquet を自分で直接読みます。

| 部品 | 種類 | 役割 | 図書館に例えると |
|---|---|---|---|
| SeaweedFS（S3） | ストレージ | ファイルを置く場所。中身の意味は知らない | 書庫 |
| Parquet | ファイル形式 | 1 つ 1 つのデータファイル（列指向） | 本 |
| Iceberg | 表の形式（仕様。動くソフトではない） | metadata.json・manifest・Parquet を組み合わせて「表」にする決まりごと | 目録の書き方の決まり |
| Apache Polaris | カタログ（REST の API サーバー） | 「表の名前 → 今の metadata.json」を管理する。コミットの受付（指し先の付け替え）と権限 | 受付カウンター |
| PostgreSQL | RDB | Polaris の記録を保存する | カウンターの台帳 |
| Trino | SQL エンジン（サーバー） | SQL を受けて、どのファイルを読むか決め、読んで集計する | 調べものをする人（SQL で頼む） |
| PyIceberg | Python のライブラリ | Python から Iceberg の表を読み書きする。converter と validate が使う | 同じことを Python から行う道具 |
| DuckDB | SQL エンジン（ライブラリ） | Parquet を S3 から直接読む。frames・索引・タグはこれで読む | カウンターを通さず、棚から直接本を取る人 |

### 読むとき（Trino）

`SELECT count(*) FROM iceberg.telemetry.imu` を実行すると:

```
Trino ──①「telemetry.imu はどこ？」（REST、トークン付き）──▶ Polaris ──▶ PostgreSQL
      ◀─②「今の版は s3://…/00002-….metadata.json」────────────┘
  │
  ├─③ metadata.json → manifest list → manifest を S3 から読む（目録をたどる）
  ├─④ 条件に合うデータファイルだけ選ぶ（パーティション、最小値・最大値）
  └─⑤ その Parquet を S3 から直接読んで集計する
```

Polaris が関わるのは ①② だけで、③〜⑤ は Trino と S3 の間で完結します。
PyIceberg も同じ手順で読むので、同じ Polaris に聞けば Trino と同じ版・同じ件数になります（[setup/07-iceberg.md](setup/07-iceberg.md) 手順 11）。

### 書くとき（converter）

```
converter（PyIceberg）
  ├─① Parquet を S3 に直接書く（まだ表の一部ではない）
  └─②「今の版が 00001 のままなら、00002 に付け替えて」──▶ Polaris ──▶ PostgreSQL に記録
                                                    （ほかの書き手が先に変えていたら拒否 → 読み直してやり直す）
```

### カタログが無いとどうなるか

| やりたいこと | カタログなしで | 理由 |
|---|---|---|
| frames・索引・タグを読む（ふつうの Parquet） | できる（DuckDB で直接） | 表の版の管理が要らない。置いた場所を読むだけ |
| Iceberg の表を、名前で読む | できない | 「今の版はどれか」を誰も知らない |
| Iceberg の表を、metadata.json のパスを指定して読む | 読むだけならできる | 最新の版を自分で探す必要があり、古い版を読む恐れがある |
| Iceberg の表に書く | 安全にはできない | 付け替えを 1 か所で受け付ける者がいないと、2 つの書き手が同時に書いたとき片方の変更が消える |

カタログは、検索のためというより、**表の「今の版」を 1 つに決め、同時に書いても壊れないようにするため**に要ります。
Polaris でなくてもよく、テストでは同じコードのまま SQLite のカタログで動きます（「カタログに RDB は必須か」）。

### このリポジトリで、誰がどこで使っているか

| 部品 | 使う所 |
|---|---|
| Polaris、Trino、PostgreSQL | Namespace `lakehouse` で常に動いているサーバー |
| PyIceberg | converter（書く）、validate（数える）、ホストからの確認（[setup/07-iceberg.md](setup/07-iceberg.md) 手順 11） |
| Trino | 手で SQL を投げるとき、保守のワークフロー（[pipelines/iceberg-maintenance.yaml](../pipelines/iceberg-maintenance.yaml)） |
| DuckDB | validate の frames の件数、indexer の選別 |

## 10. 手元で試す

クラスタを使わず、ローカルのディレクトリを raw / derived / curated に見立てて、converter と indexer を動かせます
（テストと同じく、Iceberg のカタログは SQLite）。`L` は作業用のディレクトリです。

```bash
L=<作業用のディレクトリ（絶対パス）>
mkdir -p $L/raw $L/derived $L/curated $L/warehouse
# 生成器で、動画付きのセッションを 4 本作る（seed 1 なら、夜・雨のセッションが 1 本入る）
uv run --project apps/mcap-generator mcap-generate --video --devices 1 --sessions-per-device 4 \
  --min-duration 20 --max-duration 20 --seed 1 --out $L/raw

export RAW_URI=$L/raw DERIVED_URI=$L/derived CURATED_URI=$L/curated
export PYICEBERG_CATALOG__MINI_MLOPS__TYPE=sql
export PYICEBERG_CATALOG__MINI_MLOPS__URI=sqlite:///$L/catalog.db
export PYICEBERG_CATALOG__MINI_MLOPS__WAREHOUSE=file://$L/warehouse
unset AWS_ENDPOINT_URL   # .env を読み込んだシェルなら外す

(cd apps/converter && uv run converter convert && uv run converter validate)
(cd apps/indexer && uv run indexer build-index && uv run indexer tag \
  && uv run indexer select --dataset night-rain --version 1 --sql night_rain)
```

中身は DuckDB で見られます（`apps/converter` か `apps/indexer` の環境で）:

```bash
cd apps/indexer
uv run python -c "import duckdb; print(duckdb.sql(\"select segment_id, tags from read_parquet('$L/derived/tags/segments.parquet')\"))"
uv run python -c "import duckdb; print(duckdb.sql(\"select * from read_parquet('$L/derived/index/gops/**/*.parquet', hive_partitioning=false) limit 3\"))"
```

Iceberg の表は PyIceberg で読めます（`apps/converter` の環境で）:

```bash
cd apps/converter
uv run python -c "
from converter import lake
t = lake.open_catalog().load_table('telemetry.gnss')
print(t.spec()); print([s.summary for s in t.snapshots()])
print(t.scan().to_arrow().slice(0, 3).to_pylist())"
```

DuckDB は時刻を手元のタイムゾーンで表示します（例: `19:06:24+09` は `10:06:24 UTC` と同じ時刻）。
