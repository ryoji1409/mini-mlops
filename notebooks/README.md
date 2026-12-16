# notebooks — データレイクの棚卸し

## これは何か

データレイク（raw / derived / curated の各ゾーンと Iceberg の表）に **何が・どこに・どれだけあるか** を一覧にするノートブックです。

- `inventory.ipynb` … 棚卸しのノートブック（読むだけで、何も書き換えない）
- `src/lake_inventory/` … ノートブックから使う小さなライブラリ（テスト付き）

ノートブックで分かること:

| 節 | 中身 | 読むもの |
|---|---|---|
| 1. Iceberg のカタログ | 表ごとの件数・データファイル数・サイズ・スナップショット数・パーティション | カタログ（今のスナップショットの集計値） |
| 2. ゾーンごとの全体像 | データセットごとのファイル数・サイズ・セッション数・拡張子・最終更新 | ファイルの一覧だけ |
| 3. raw のセッション一覧 | デバイス・時刻・長さ・時間帯・天候・メッセージ数、条件ごとの件数 | 各セッションの `metadata.json` |
| 4. Parquet のデータセット | 行数と列（スキーマ） | Parquet のフッターだけ |
| 5. 中身を少し見る | 指定したデータセットの先頭の数行 | 先頭のファイルの最初の数行 |
| 6. Iceberg の表の中身 | スキーマ（フィールド ID 付き）と先頭の数行 | カタログ経由で今のスナップショット |

データ本体はほとんど読まないので、ゾーンが大きくなっても軽く動きます（ファイルの一覧と、Parquet ごとのフッターの読み出しはファイル数に比例します）。

ノートブックは VS Code などのエディタで開いて実行します（このプロジェクトに入っているのはカーネル `ipykernel` だけで、JupyterLab は入れていません）。

## 実行手順

### クラスタのデータを見る

S3（SeaweedFS）と Polaris に port-forward 越しにつなぎます（[docs/setup/07-iceberg.md](../docs/setup/07-iceberg.md) 手順 11 と同じ設定）。

```bash
cd notebooks
uv sync                                     # 依存（ipykernel を含む）を入れる

set -a; source ../.env; set +a              # S3 の接続先とキー（AWS_ENDPOINT_URL など）
kubectl -n storage port-forward svc/seaweedfs-all-in-one 8333:8333 &
kubectl -n lakehouse port-forward svc/polaris 8181:8181 &

export PYICEBERG_CATALOG__MINI_MLOPS__TYPE=rest \
  PYICEBERG_CATALOG__MINI_MLOPS__URI=http://localhost:8181/api/catalog \
  PYICEBERG_CATALOG__MINI_MLOPS__WAREHOUSE=mini_mlops \
  PYICEBERG_CATALOG__MINI_MLOPS__SCOPE=PRINCIPAL_ROLE:ALL \
  PYICEBERG_CATALOG__MINI_MLOPS__S3__ENDPOINT=http://localhost:8333 \
  PYICEBERG_CATALOG__MINI_MLOPS__HEADER__X_ICEBERG_ACCESS_DELEGATION= \
  PYICEBERG_CATALOG__MINI_MLOPS__CREDENTIAL="$(kubectl -n mlops get secret pipeline-iceberg-credentials -o jsonpath='{.data.PYICEBERG_CATALOG__MINI_MLOPS__CREDENTIAL}' | base64 -d)"

code inventory.ipynb                        # このシェルから起動すると、環境変数がカーネルに引き継がれる
```

エディタでカーネルに `notebooks/.venv` の Python を選び、上から順に実行します。

カタログにつながらなくても、ファイルの棚卸し（2〜5）はできます（1 と 6 は飛ばされる）。

### 手元のディレクトリを見る

[docs/data-walkthrough.md](../docs/data-walkthrough.md) の「手元で試す」で作ったディレクトリ（`L`）を見るときは、ゾーンの場所を環境変数で差し替えます。

```bash
export RAW_URI=$L/raw DERIVED_URI=$L/derived CURATED_URI=$L/curated
export PYICEBERG_CATALOG__MINI_MLOPS__TYPE=sql \
  PYICEBERG_CATALOG__MINI_MLOPS__URI=sqlite:///$L/catalog.db \
  PYICEBERG_CATALOG__MINI_MLOPS__WAREHOUSE=file://$L/warehouse
unset AWS_ENDPOINT_URL
code inventory.ipynb
```

## 動作確認コマンド

```bash
cd notebooks
uv run pytest -q
```

期待される出力:

```
...............                                                          [100%]
15 passed
```

手元のディレクトリ（「手元で試す」の 4 セッション）でノートブックを実行すると、例えば次のようになります。

- 1. … `telemetry.gnss`（800 行）と `telemetry.imu`（8000 行）、どちらもスナップショット 1 つ
- 2. … derived に `_manifests`（4 ファイル）、`frames/front`（4 ファイル、4 セッション）、`index/gops`、`index/routes`、`tags`
- 3. … 4 セッション。時間帯 × 天候の表で night × rain が 1
- 4. … `frames/front` 400 行、`tags` 8 行 など

## よくあるエラーと対処

| 症状 | 原因 | 対処 |
|---|---|---|
| 1. で「カタログにつながらないので、Iceberg の表は飛ばします: URI missing …」 | カタログの環境変数が、カーネルに渡っていない | 環境変数を設定したシェルからエディタを起動し直す（起動済みのエディタには後から設定した環境変数が渡らない） |
| 1. で `Credential vending was requested …` | REST カタログに資格情報の配布を求めている（SeaweedFS には STS が無い） | `PYICEBERG_CATALOG__MINI_MLOPS__HEADER__X_ICEBERG_ACCESS_DELEGATION=`（空）を設定する |
| 2. ですべてのゾーンが空 | ゾーンの場所が違う、または S3 につながっていない | セル 1 の `ZONES` の値と、port-forward・`AWS_ENDPOINT_URL` を確かめる |
| 2. の `(Iceberg)` の行のファイル数が、1. の `data_files` より多い | 古いスナップショットのファイルや孤立ファイルも数えている | 正常。保守のワークフロー（[pipelines/iceberg-maintenance.yaml](../pipelines/iceberg-maintenance.yaml)）で減る |
| 2. の `sessions` が 0 | そのデータセットのパスに `session_id=` が無い（`index/gops` などはファイル名がセッション） | 正常。セッション数はパーティション `session_id=` があるものだけ数える |
| 5. で `ValueError: データセット … に Parquet ファイルがありません` | `DATASET` の名前が違う、または JSON だけのデータセット | 2. の表の `dataset` 列の名前をそのまま入れる |
