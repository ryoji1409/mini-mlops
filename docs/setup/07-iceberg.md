# フェーズ 7: Iceberg の表（Apache Polaris）と Trino

変換器（Ray Data）が telemetry（imu / gnss）を **Iceberg の表** に書くようにし、
表の一覧を **Apache Polaris**（Iceberg REST カタログ）で管理し、**Trino** から SQL で読む・保守するところまでを作ります。

**なぜ**: 表の形式（Iceberg）とカタログの口（Iceberg REST）を固定しておけば、部品ごとに AWS のマネージドへ差し替えられます
（カタログ → Glue Data Catalog / S3 Tables、Trino → Athena。変換器は同じコードのまま、環境変数の接続先を替えるだけ）。

| 部品 | この環境 | AWS では |
|---|---|---|
| 表の形式 | Iceberg（SeaweedFS の `s3://derived/iceberg/`） | Iceberg（S3） |
| カタログ | Apache Polaris 1.9.0 + PostgreSQL 17 | Glue Data Catalog / S3 Tables |
| SQL・保守 | Trino 484 | Athena |
| 書き込み | 変換器 0.3.0（Ray Data + PyIceberg） | 同じ |

frames（JPEG）は今までどおり Parquet のファイルのままです（データセット作成が読む）。
構成の説明は [apps/converter/README.md](../../apps/converter/README.md)・[platform/README.md](../../platform/README.md)・[pipelines/README.md](../../pipelines/README.md)。

**確かめること**:

1. Polaris にカタログ `mini_mlops` ができ、Trino から表 `telemetry.imu` / `telemetry.gnss` が見える
2. 変換（force）の後、Trino の件数が検証（validate）の件数と一致する
3. 再実行すると全部スキップされ、表のスナップショット（表の版）が増えない
4. 1 デバイス分だけ作り直すと、行が入れ替わるだけで件数は変わらない
5. 保守のワークフローで、ファイル数・スナップショット数が減る
6. 別のエンジン（ホストの PyIceberg）からも、Polaris 経由で同じ件数が読める

## 前提

- フェーズ 2・3 が終わっていて、raw に全セッションがある
- ホストのシェルで `.env` を読み込み（`set -a; source .env; set +a`）、S3 の port-forward（`localhost:8333`）が動いている
- メモリ: Trino 3Gi・Polaris 1Gi・PostgreSQL 256Mi（requests = limits、計 約 4.3GB）。空きのあるノードに置かれる（ノードは固定していない）

```bash
kubectl top nodes        # どこかのノードに 3Gi 以上の空きがあること（Trino が 1 つの Pod で 3Gi）
```

## 1. Secret を作る（lakehouse）

`.env` に次の 2 つを足して、値を決めます（ランダムな文字列。`openssl rand -hex 16` など）。`.env` はコミットされません。

```
POLARIS_DB_PASSWORD=
POLARIS_ROOT_SECRET=
```

```bash
# .env を読み込み直し、値が入っていることを確かめる（空のまま Secret を作ると、PostgreSQL が起動しない）
set -a; source .env; set +a
for v in POLARIS_DB_PASSWORD POLARIS_ROOT_SECRET PIPELINE_AWS_ACCESS_KEY_ID PIPELINE_AWS_SECRET_ACCESS_KEY; do
  [ -n "$(printenv "$v")" ] && echo "OK  $v" || echo "空  $v ← .env に書いてから、もう一度 source する"
done

kubectl create namespace lakehouse --dry-run=client -o yaml | kubectl apply -f -

# PostgreSQL のユーザー・パスワードと、Polaris からの接続先（currentSchema = Polaris の表を置くスキーマ）
kubectl -n lakehouse create secret generic polaris-db \
  --from-literal=username=polaris \
  --from-literal=password="$POLARIS_DB_PASSWORD" \
  --from-literal=jdbcUrl='jdbc:postgresql://postgres.lakehouse.svc:5432/polaris?currentSchema=polaris_schema' \
  --dry-run=client -o yaml | kubectl apply -f -

# Polaris の root の資格情報（形式: realm,client_id,client_secret）。初期化と、カタログ・権限の設定にだけ使う
kubectl -n lakehouse create secret generic polaris-root \
  --from-literal=credential="POLARIS,root,$POLARIS_ROOT_SECRET" \
  --dry-run=client -o yaml | kubectl apply -f -

# Polaris 自身が S3 に書くとき（表の metadata.json）のキー。パイプライン用の S3 ユーザー（derived の読み書き）を使う
kubectl -n lakehouse create secret generic polaris-storage \
  --from-literal=awsAccessKeyId="$PIPELINE_AWS_ACCESS_KEY_ID" \
  --from-literal=awsSecretAccessKey="$PIPELINE_AWS_SECRET_ACCESS_KEY" \
  --dry-run=client -o yaml | kubectl apply -f -

# 値の長さだけ表示する（中身は出さない）。password と credential が 0 でないこと
kubectl -n lakehouse get secret polaris-db polaris-root polaris-storage -o json \
  | python3 -c "import json,sys,base64; [print(i['metadata']['name'], {k: len(base64.b64decode(v)) for k, v in i['data'].items()}) for i in json.load(sys.stdin)['items']]"
```

## 2. PostgreSQL を入れる

```bash
kubectl apply -k platform/manifests/lakehouse
kubectl -n lakehouse rollout status statefulset/postgres --timeout=5m
kubectl -n lakehouse exec postgres-0 -- psql -U polaris -d polaris -c '\dn'
```

期待される出力（`polaris_schema` がある）:

```
      List of schemas
      Name      |       Owner
----------------+-------------------
 polaris_schema | polaris
 public         | pg_database_owner
```

## 3. Polaris を初期化する（1 回だけ）

Polaris の Helm chart には初期化の仕組みが無いので、公式の管理ツールを Job で 1 回流します（realm `POLARIS` と root の資格情報を DB に作る）。

```bash
kubectl apply -f platform/manifests/lakehouse/polaris-bootstrap-job.yaml
kubectl -n lakehouse wait --for=condition=complete job/polaris-bootstrap --timeout=5m
kubectl -n lakehouse logs job/polaris-bootstrap | tail -2
```

期待される出力:

```
Realm 'POLARIS' successfully bootstrapped.
Bootstrap completed successfully.
```

## 4. Polaris を入れる

```bash
helmfile -f platform/helmfile.yaml apply --selector name=polaris
kubectl -n lakehouse get pods -l app.kubernetes.io/name=polaris
kubectl -n lakehouse port-forward svc/polaris 8181:8181 &

# root でトークンを取る（以降の手順 5 で使う）
TOKEN=$(curl -s http://localhost:8181/api/catalog/v1/oauth/tokens \
  -d grant_type=client_credentials -d client_id=root -d client_secret="$POLARIS_ROOT_SECRET" -d scope=PRINCIPAL_ROLE:ALL \
  | python3 -c "import json,sys; print(json.load(sys.stdin)['access_token'])")
echo "${#TOKEN}"     # 数百文字なら OK
```

## 5. カタログと、変換器・Trino の資格情報を作る

カタログ `mini_mlops` を `s3://derived/iceberg` に作ります。SeaweedFS には STS（一時的な資格情報を発行する仕組み）が無いので、
`stsUnavailable: true`（Polaris は資格情報を配らず、変換器・Trino は自分の S3 のキーで直接つなぐ）にします。
S3 の接続先は `endpointInternal`（Polaris 自身が使う）だけを書き、`endpoint` は書きません。`endpoint` を書くと、Polaris がそれを
表を読むクライアントに配り、クライアント側の設定（s3.endpoint）より優先されます。クラスタの外（ホストの port-forward 越し）からは
クラスタ内の名前を引けないので、手順 11 が `Could not resolve host: seaweedfs-all-in-one.storage.svc` で失敗します。

```bash
M=http://localhost:8181/api/management/v1
H=(-H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json')

curl -s -X POST $M/catalogs "${H[@]}" -d '{"catalog": {"name": "mini_mlops", "type": "INTERNAL",
  "properties": {"default-base-location": "s3://derived/iceberg"},
  "storageConfigInfo": {"storageType": "S3", "allowedLocations": ["s3://derived/iceberg"], "region": "us-east-1",
    "endpointInternal": "http://seaweedfs-all-in-one.storage.svc:8333", "pathStyleAccess": true, "stsUnavailable": true}}}' -w '\n%{http_code}\n'

# 表の中身を読み書きできるカタログのロール writer
curl -s -X POST $M/catalogs/mini_mlops/catalog-roles "${H[@]}" -d '{"catalogRole": {"name": "writer"}}' -w '%{http_code}\n'
curl -s -X PUT $M/catalogs/mini_mlops/catalog-roles/writer/grants "${H[@]}" -d '{"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}}' -w '%{http_code}\n'

# 変換器（pipeline）と Trino（trino）のプリンシパル。それぞれ writer を持つロールを付ける
for P in pipeline trino; do
  curl -s -X POST $M/principals "${H[@]}" -d "{\"principal\": {\"name\": \"$P\"}}" > /tmp/polaris-$P.json
  curl -s -X POST $M/principal-roles "${H[@]}" -d "{\"principalRole\": {\"name\": \"${P}_role\"}}" -w '%{http_code} '
  curl -s -X PUT $M/principals/$P/principal-roles "${H[@]}" -d "{\"principalRole\": {\"name\": \"${P}_role\"}}" -w '%{http_code} '
  curl -s -X PUT $M/principal-roles/${P}_role/catalog-roles/mini_mlops "${H[@]}" -d '{"catalogRole": {"name": "writer"}}' -w '%{http_code}\n'
done
```

期待される出力: カタログの作成が `201`、以降も `201` / `204` が並ぶ。

プリンシパルの資格情報（client_id / client_secret）は作ったときに 1 回だけ返ります。そのまま Secret に入れ、一時ファイルは消します。

```bash
cred() { python3 -c "import json,sys; c=json.load(open(sys.argv[1]))['credentials']; print(c['clientId']+':'+c['clientSecret'])" "$1"; }

# 変換器（Namespace mlops）用
kubectl -n mlops create secret generic pipeline-iceberg-credentials \
  --from-literal=PYICEBERG_CATALOG__MINI_MLOPS__CREDENTIAL="$(cred /tmp/polaris-pipeline.json)" \
  --dry-run=client -o yaml | kubectl apply -f -
# Trino（Namespace lakehouse）用。S3 のキーはパイプライン用のユーザー（保守でファイルを消すので書き込み権限が要る）
kubectl -n lakehouse create secret generic trino-iceberg \
  --from-literal=POLARIS_CREDENTIAL="$(cred /tmp/polaris-trino.json)" \
  --from-literal=AWS_ACCESS_KEY_ID="$PIPELINE_AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$PIPELINE_AWS_SECRET_ACCESS_KEY" \
  --dry-run=client -o yaml | kubectl apply -f -
rm -f /tmp/polaris-pipeline.json /tmp/polaris-trino.json

# 変換器が読むカタログの接続先（ConfigMap pipeline-iceberg）
kubectl apply -k platform/manifests/pipelines
kubectl -n mlops get configmap/pipeline-iceberg secret/pipeline-iceberg-credentials
```

### カタログの S3 の接続先を直す（`endpoint` で作ってしまった場合）

カタログは消さずに、設定だけを置き換えます（表・データはそのまま）。`currentEntityVersion` は今の版（GET の `entityVersion`）。

```bash
curl -s $M/catalogs/mini_mlops "${H[@]}" | python3 -c "import json,sys; d=json.load(sys.stdin); print(d['entityVersion'], d['storageConfigInfo'])"
V=$(curl -s $M/catalogs/mini_mlops "${H[@]}" | python3 -c "import json,sys; print(json.load(sys.stdin)['entityVersion'])")
curl -s -X PUT $M/catalogs/mini_mlops "${H[@]}" -d "{\"currentEntityVersion\": $V,
  \"storageConfigInfo\": {\"storageType\": \"S3\", \"allowedLocations\": [\"s3://derived/iceberg\"], \"region\": \"us-east-1\",
    \"endpointInternal\": \"http://seaweedfs-all-in-one.storage.svc:8333\", \"pathStyleAccess\": true, \"stsUnavailable\": true}}" -w '\n%{http_code}\n'
```

期待される出力: `200` と、`endpoint` の無い（`endpointInternal` だけの）storageConfigInfo。

資格情報をなくしたときは、`curl -s -X POST $M/principals/<名前>/rotate "${H[@]}"` で作り直して、Secret を入れ直します。

## 6. Trino を入れる

```bash
helmfile -f platform/helmfile.yaml apply --selector name=trino
kubectl -n lakehouse get pods -l app.kubernetes.io/name=trino
kubectl -n lakehouse exec deploy/trino-coordinator -- trino --execute "SHOW CATALOGS"
```

期待される出力に `iceberg` と `system` がある。表はまだ無い（変換器が最初の実行で作る）。

## 7. 変換器のイメージ（0.3.0）を push して、テンプレートを登録し直す

フェーズ 2 の手順 6・7（[02-pipeline.md](02-pipeline.md)）と同じです。版が 0.3.0 になったので、次の実行で全セッションが作り直しになります。

```bash
VERSION=$(sed -n 's/^version = "\(.*\)"$/\1/p' apps/converter/pyproject.toml); echo "$VERSION"     # 0.3.0
IMAGE=ghcr.io/${GHCR_USER}/mini-mlops-converter:${VERSION}
printf '%s' "$GHCR_TOKEN" | docker login ghcr.io -u "$GHCR_USER" --password-stdin
docker manifest inspect "$IMAGE" >/dev/null 2>&1 && echo "既にあります: $IMAGE" || echo "まだありません: $IMAGE"
git status --short apps/converter
docker buildx build --platform "${CONVERTER_PLATFORM:-linux/amd64,linux/arm64}" \
  --build-arg CONVERTER_VERSION="$VERSION" --build-arg GIT_COMMIT="$(git rev-parse --short HEAD)" \
  --tag "$IMAGE" --push apps/converter

sed "s#ghcr.io/OWNER/#ghcr.io/${GHCR_USER}/#" pipelines/mcap-convert.yaml | kubectl apply -f -
```

## 8. 変換して、Trino で数える

```bash
argo submit -n mlops --from workflowtemplate/mcap-convert -p force=true --wait
WF=$(kubectl -n mlops get wf --sort-by=.metadata.creationTimestamp -o name | tail -1 | cut -d/ -f2); echo "$WF"
argo logs -n mlops "$WF" | grep -E "検証結果" | cut -c1-200
# コミットの行は RayJob の中で出るので、RayJob（submitter の Job）のログで見る
RJ=$(kubectl -n mlops get rayjob --sort-by=.metadata.creationTimestamp -o name | tail -1 | cut -d/ -f2)
kubectl -n mlops logs job/$RJ | grep -E "にコミットしました|変換結果" | cut -c1-160

kubectl -n lakehouse exec deploy/trino-coordinator -- trino --catalog iceberg --schema telemetry --execute "
  SELECT 'imu' AS tbl, count(DISTINCT session_id) AS sessions, count(*) AS row_count FROM imu
  UNION ALL SELECT 'gnss', count(DISTINCT session_id), count(*) FROM gnss"
```

期待される出力:

- ログに `telemetry.imu にコミットしました（セッション N 件、ファイル N 個）` と gnss の同じ行が 1 回ずつ、`検証結果` が `"ok": N, … "orphans": 0`
- Trino の `sessions` が N（隔離を除いたセッション数）、`row_count` が validate のログの imu / gnss の合計と一致

## 9. 再実行・1 デバイス分の作り直し

```bash
snap() { kubectl -n lakehouse exec deploy/trino-coordinator -- trino --catalog iceberg --schema telemetry \
  --execute 'SELECT (SELECT count(*) FROM "imu$snapshots"), (SELECT count(*) FROM imu)'; }
snap                                                    # スナップショット数・行数（前）

# 再実行 → 全部スキップ。表にはコミットしない
argo submit -n mlops --from workflowtemplate/mcap-convert --wait
snap                                                    # 前と同じ

# 1 デバイス分だけ作り直す（D は任意のデバイス。そのデバイスのセッションの行が入れ替わる）
D=$(kubectl -n lakehouse exec deploy/trino-coordinator -- trino --catalog iceberg --schema telemetry --execute 'SELECT min(device_id) FROM imu' | tr -d '"'); echo "$D"
argo submit -n mlops --from workflowtemplate/mcap-convert -p force=true -p device-id="$D" --wait
snap                                                    # スナップショット数が増え、行数は同じ
```

## 10. 表を保守する

```bash
kubectl apply -f pipelines/iceberg-maintenance.yaml
# 動作確認なので、保持期間 0s（今すぐ消す）で実行する。普段は既定の 7d
argo submit -n mlops --from workflowtemplate/iceberg-maintenance -p retention=0s --wait
WF=$(kubectl -n mlops get wf --sort-by=.metadata.creationTimestamp -o name | tail -1 | cut -d/ -f2)
argo logs -n mlops "$WF" | grep -A4 -E "AS snapshots"
```

期待される出力: 表ごとに、保守の前の `snapshots` / `files` より、後の値が小さい（1 セッション 1 ファイルのファイルがまとめられ、古い版が消える）。

ファイルは「パーティション（device × 日）ごとに 1 つ」までしか減りません。optimize はパーティションをまたいでまとめないためです
（この環境では 116 → 93。1 日に同じデバイスのセッションが複数ある所だけがまとまる）。パーティションの数は
`SELECT count(*) FROM (SELECT DISTINCT device_id, date(timestamp) FROM imu)` で確かめられます。

## 11. 別のエンジン（ホストの PyIceberg）から読む

Trino 以外からも、同じカタログ（Polaris）経由で同じ表が読めることを確かめます。ホストから port-forward（Polaris 8181・S3 8333）越しに読みます。
変換器のプリンシパルの資格情報を Secret から取り出して使います（表示しない）。

```bash
cd apps/converter
export PYICEBERG_CATALOG__MINI_MLOPS__TYPE=rest \
  PYICEBERG_CATALOG__MINI_MLOPS__URI=http://localhost:8181/api/catalog \
  PYICEBERG_CATALOG__MINI_MLOPS__WAREHOUSE=mini_mlops \
  PYICEBERG_CATALOG__MINI_MLOPS__SCOPE=PRINCIPAL_ROLE:ALL \
  PYICEBERG_CATALOG__MINI_MLOPS__S3__ENDPOINT=http://localhost:8333 \
  PYICEBERG_CATALOG__MINI_MLOPS__HEADER__X_ICEBERG_ACCESS_DELEGATION= \
  PYICEBERG_CATALOG__MINI_MLOPS__CREDENTIAL="$(kubectl -n mlops get secret pipeline-iceberg-credentials -o jsonpath='{.data.PYICEBERG_CATALOG__MINI_MLOPS__CREDENTIAL}' | base64 -d)"
uv run python -c "
from converter import lake
c = lake.open_catalog()
for d in lake.TELEMETRY_TABLES:
    n = lake.count_by_session(c, d, None)
    print(d, len(n), sum(n.values()))
"
cd ../..
```

期待される出力: imu / gnss それぞれのセッション数と行数が、手順 8 の Trino の値と同じ。

## 12. 古い telemetry の Parquet を消す（確認してから）

フェーズ 7 より前に変換器が書いた `s3://derived/telemetry/` の Parquet は、もう更新されません（変換器は消しません）。
手順 8 の Trino の件数を確かめてから消します。**データの削除なので、実行する前に中身を確かめてください。**

```bash
aws s3 ls s3://derived/telemetry/ --recursive --summarize | tail -2     # 消す前の数と大きさ
# aws s3 rm s3://derived/telemetry/ --recursive                         # 確かめてから、コメントを外して実行
```

`s3://derived/iceberg/` と `s3://derived/frames/` は消さないこと。

## 13. 記録する

`notes/progress.md` に、手順 8〜11 の数字（セッション数・行数・スナップショット数とファイル数の前後）と、Pod のメモリ（`kubectl -n lakehouse top pod`）を書きます。

## よくあるエラーと対処

| 症状 | 原因と対処 |
|---|---|
| postgres の Pod が CrashLoopBackOff、ログに `Database is uninitialized and superuser password is not specified` | Secret polaris-db の password が空（`.env` を読み込まずに手順 1 を実行した）。`.env` を source して手順 1 の Secret を作り直し、`kubectl -n lakehouse delete pod postgres-0` |
| 初期化の Job が `ERROR: no schema has been selected to create in` | PostgreSQL に `polaris_schema` が無い。PVC が前からあって初期化の SQL（postgres-init）が流れなかった場合は `kubectl -n lakehouse exec postgres-0 -- psql -U polaris -d polaris -c 'CREATE SCHEMA IF NOT EXISTS polaris_schema'` |
| Polaris の Pod が起動しない（DB に接続できない） | Secret polaris-db の jdbcUrl・パスワード、PostgreSQL の Pod が Ready か。`kubectl -n lakehouse logs deploy/polaris` |
| ホストの PyIceberg が `Could not resolve host: seaweedfs-all-in-one.storage.svc` | カタログの `endpoint`（クライアントに配られる S3 の接続先）にクラスタ内の名前が入っている。手順 5 のとおり `endpointInternal` だけにする（作成済みなら、手順 5 の「カタログの S3 の接続先を直す」） |
| 変換器が `ServerError: SdkClientException: Unable to load credentials from any of the providers in the chain`（表を作るとき） | Polaris のサーバー自身が S3 のキーを持っていない（表の metadata.json は Polaris が書く）。values/polaris.yaml の extraEnv（AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY ← Secret polaris-storage）を入れて `helmfile … apply --selector name=polaris`。Secret を作り直したときも Pod の再起動が要る |
| トークンの取得が `unauthorized_client` | root の資格情報が違う（手順 1 の `POLARIS_ROOT_SECRET` と、初期化に使った Secret polaris-root）。初期化済みの realm は再初期化で変わらない |
| 変換器・PyIceberg が `Credential vending was requested … but no credentials are available` | カタログに一時的な資格情報を要求している。ConfigMap pipeline-iceberg の `…__HEADER__X_ICEBERG_ACCESS_DELEGATION` が空で入っているか（キーごと無いと要求してしまう） |
| 変換器が `Forbidden` / `NotAuthorized`（Polaris） | プリンシパルに writer のロールが付いていない（手順 5 のロールの付け方）。Secret pipeline-iceberg-credentials の値 |
| Trino が `Retention specified … is shorter than the minimum retention` | 保持期間が Trino の下限（7d）より短い。保守のワークフローは下限もセッションの設定で下げている。手で実行するときは `--session iceberg.expire_snapshots_min_retention=0s` などを付ける |
| Trino の Pod が Pending（Insufficient memory） | 3Gi の空きがあるノードが無い。`kubectl top nodes` で空きを確認し、他のジョブが終わってから / ノードのメモリを増やしてから |
| validate が `ORPHAN`（マニフェストの無い出力） | 表に、マニフェストの無いセッションの行がある（変換の途中で落ちた・raw から消えたセッション）。そのセッションを force で作り直すと消える |
