# 追加検証: Apache Spark で MCAP を変換する（Ray Data 版との比較）

フェーズ 2 の変換（raw の MCAP → derived の Parquet）を、Apache Spark（PySpark）でも作り、
Kubeflow Spark Operator の SparkApplication として Kueue のキュー経由で動かします。
Ray Data 版（[02-pipeline.md](02-pipeline.md)）と同じ入力を変換し、中身が一致するかを照合して、所要時間・メモリ・運用の手間を比べます。
比べた結果と、マネージドサービス（EMR on EKS / EMR Serverless / Glue）へ持っていくときの対応表は [docs/ray-vs-spark.md](../ray-vs-spark.md)。

構成の説明は [apps/spark-converter/README.md](../../apps/spark-converter/README.md)・[pipelines/README.md](../../pipelines/README.md)・[platform/README.md](../../platform/README.md)。

**確かめること**:

1. SparkApplication が Kueue の data-processing キューを通って（Workload が作られ、受け入れられてから）動く
2. 変換したセッションが、Ray 版の出力と行数・中身とも一致する（照合で「違う 0」）
3. 再実行すると、全セッションがスキップされる
4. 所要時間・Pod のメモリ・イメージの大きさを記録する

## 前提

- フェーズ 2・3 が終わっていて、Ray 版の変換（`mcap-convert`）で s3://derived に全セッションの出力がある（照合の正解）
- port-forward（S3 の `localhost:8333`）が動いている。argo CLI・Docker（buildx）・helmfile がある
- コマンドはすべてリポジトリのルートで、`.env` を読み込んだシェルで実行する（`set -a; source .env; set +a`）

## 0. SeaweedFS の volume の枠を広げる

SeaweedFS は、データを volume（1 個 64MB）に詰め、バケットごとに 7 個ずつまとめて確保します。枠が 64 個だと、
データが 2GB 程度でも枠を使い切り、Spark 版の出力を書くときに 500（`No writable volumes and no free volumes left`）になりました。
[platform/values/seaweedfs.yaml](../../platform/values/seaweedfs.yaml) の `maxVolumes` を 128 にしてあります（容量の上限は PVC の大きさのまま）。

**SeaweedFS の Pod が再起動します**。その間は S3 が止まるので、ほかのワークフローが動いていないことを確かめてから行い、終わったら port-forward を張り直します。

```bash
argo list -n mlops --running                     # 何も動いていないこと
helmfile -f platform/helmfile.yaml -l name=seaweedfs diff     # 差分: -volume.max=128（または maxVolumes の 1 行）
helmfile -f platform/helmfile.yaml -l name=seaweedfs apply
kubectl -n storage rollout status deploy/seaweedfs-all-in-one --timeout=5m
kubectl -n storage exec deploy/seaweedfs-all-in-one -- wget -qO- http://localhost:9333/dir/status | python3 -c "import json,sys; t=json.load(sys.stdin)['Topology']; print('Max', t['Max'], 'Free', t['Free'])"
kubectl -n storage port-forward svc/seaweedfs-all-in-one 8333:8333 &      # 張り直す
```

期待される出力: `Max 128 Free 64` 前後（Free は使っている数によって変わる）

## 1. Kueue の Spark 連携を有効にする

Kueue 0.20.7 では SparkApplication との連携が Alpha の機能で、既定では無効です。
[platform/values/kueue.yaml](../../platform/values/kueue.yaml) で機能フラグ `SparkApplicationIntegration` と、
連携の一覧の `sparkoperator.k8s.io/sparkapplication` を足してあります。**有効にしないと、SparkApplication がキューを素通りしてすぐ動きます**。

```bash
helmfile -f platform/helmfile.yaml -l name=kueue diff     # 差分: --feature-gates=SparkApplicationIntegration=true と frameworks の 1 行
helmfile -f platform/helmfile.yaml -l name=kueue apply
kubectl -n kueue-system rollout status deploy/kueue-controller-manager --timeout=5m
kubectl -n kueue-system get deploy kueue-controller-manager -o jsonpath='{.spec.template.spec.containers[0].args}' | tr ',' '\n' | grep feature
```

期待される出力（最後の行）:

```
"--feature-gates=SparkApplicationIntegration=true"
```

## 2. Spark Operator を入れる

```bash
helmfile -f platform/helmfile.yaml -l name=spark-operator diff
helmfile -f platform/helmfile.yaml -l name=spark-operator apply
kubectl -n spark-operator get pods
kubectl get crd | grep sparkoperator
kubectl -n mlops get sa spark-operator-spark
```

期待される出力:

```
NAME                                         READY   STATUS    RESTARTS   AGE
spark-operator-controller-xxxxxxxxxx-xxxxx   1/1     Running   0          1m
spark-operator-webhook-xxxxxxxxxx-xxxxx      1/1     Running   0          1m
scheduledsparkapplications.sparkoperator.k8s.io   …
sparkapplications.sparkoperator.k8s.io            …
spark-operator-spark   0         1m
```

`spark-operator-spark` は driver の Pod が使う ServiceAccount です（executor の Pod を作る権限付き。チャートが mlops に作る）。

## 3. ワークフロー用の権限を作る

```bash
kubectl apply -k platform/manifests/pipelines      # spark-pipeline の ServiceAccount / Role / RoleBinding が増える（他は unchanged）
kubectl -n mlops auth can-i create sparkapplications.sparkoperator.k8s.io --as=system:serviceaccount:mlops:spark-pipeline
```

期待される出力（最後の行）: `yes`

## 4. イメージをビルドして GHCR に push する

タグは `apps/spark-converter/pyproject.toml` の `version` です（マニフェストに変換器の版として記録される）。
ビルドの起点は `apps/` です（変換器 apps/converter をライブラリとして使うため）。

```bash
printf '%s' "$GHCR_TOKEN" | docker login ghcr.io -u "$GHCR_USER" --password-stdin
V=$(sed -n 's/^version = "\(.*\)"$/\1/p' apps/spark-converter/pyproject.toml)
IMAGE=ghcr.io/${GHCR_USER}/mini-mlops-spark-converter:${V}
docker manifest inspect "$IMAGE" >/dev/null 2>&1 && echo "既にあります: $IMAGE" || echo "まだありません: $IMAGE"
git status --short apps/spark-converter apps/converter
docker buildx build --platform "${CONVERTER_PLATFORM:-linux/amd64,linux/arm64}" \
  --build-arg SPARK_CONVERTER_VERSION="$V" --build-arg GIT_COMMIT="$(git rev-parse --short HEAD)" \
  --tag "$IMAGE" --push -f apps/spark-converter/Dockerfile apps
docker buildx imagetools inspect "$IMAGE" | head -4
```

イメージは展開後で約 2.8GB です（Spark 本体と Java で約 1GB、S3 用の AWS SDK の jar が約 0.7GB、Python と依存）。

## 5. WorkflowTemplate を登録する

```bash
sed "s#ghcr.io/OWNER/#ghcr.io/${GHCR_USER}/#" pipelines/mcap-convert-spark.yaml | kubectl apply -f -
kubectl -n mlops get workflowtemplate mcap-convert-spark
```

## 6. 実行して、キューを通ったことを確かめる

```bash
argo submit -n mlops --from workflowtemplate/mcap-convert-spark
WF=$(kubectl -n mlops get wf --sort-by=.metadata.creationTimestamp -o name | tail -1 | cut -d/ -f2); echo "$WF"
# SparkApplication と Kueue の Workload（数秒おきに何度か実行する）
kubectl -n mlops get sparkapplication,workload | grep -E "NAME|spark"
kubectl -n mlops get pods -o wide | grep -E "NAME|spark"
```

期待される出力（受け入れられた後）:

```
NAME                                                     STATUS    ATTEMPTS   …
sparkapplication.sparkoperator.k8s.io/mcap-convert-spark-xxxxx   RUNNING   1   …
NAME                                                         QUEUE             RESERVED IN       ADMITTED   FINISHED
workload.kueue.x-k8s.io/sparkapplication-mcap-convert-spark-xxxxx-xxxxx   data-processing   data-processing   True
mcap-convert-spark-xxxxx-driver     1/1   Running   …
mcap-convert-spark-…-exec-1         1/1   Running   …
mcap-convert-spark-…-exec-2         1/1   Running   …
```

- **Workload が無いのに driver の Pod が動いている**場合は、Kueue の連携が効いていません（手順 1 をやり直す。よくあるエラー参照）
- Workload の `ADMITTED` が `False` のままなら、ほかのジョブが枠を使っています（`kubectl -n mlops describe workload <名前>` の Message）

メモリと CPU を、動いている間に数回見ておきます（比較表に書く）:

```bash
# driver・executor（Spark が付けるラベル spark-role）と、照合のステップの Pod
kubectl -n mlops top pod -l 'spark-role in (driver,executor)'
kubectl -n mlops top pod -l workflows.argoproj.io/workflow="$WF"
```

`kubectl top pod` をラベルなしで実行すると、メトリクスの無い古い Pod が 1 つでもあると全体が `error: Metrics not available for pod …` で止まります。ラベルで絞ってください。
executor は数分で終わり、メトリクスは 15〜60 秒遅れて出るので、変換の間は 10 秒おきくらいに見ます。

終わるのを待って、結果を見ます:

```bash
argo wait -n mlops "$WF"; argo get -n mlops "$WF"
APP=$(kubectl -n mlops get sparkapplication --sort-by=.metadata.creationTimestamp -o name | tail -1 | cut -d/ -f2)
kubectl -n mlops logs "$APP-driver" | grep -E "セッション [0-9]+ 件|変換結果|を書きました"
argo logs -n mlops "$WF" | grep -E "\| (OK|\*\*違う\*\*) \||組のうち" | tail -5
```

期待される出力（1 回目。セッションの数は raw にあるセッションの数）:

```
… セッション N 件: 変換対象 N / {'pending': N} / metadata 不正 0
… imu を書きました（s3a://derived/spark/telemetry/imu）
… gnss を書きました（…）
… frames_front を書きました（…）
… 変換結果: {"converted": N, "skipped": 0, "quarantined": {}, "failed": {}, "max_files_per_batch": 1}
…
M 組のうち 一致 M / 違う 0
```

- 照合（compare）は、Ray 版にも Spark 版にもある全セッション・全データセットの組を比べます。「違う」が 1 つでもあると、compare ステップが失敗します
- Ray 版で隔離されたセッションは、Spark 版でも同じ理由で隔離されます（`aws s3 ls s3://derived/spark/_quarantine/`）

## 7. 再実行で全部スキップされることを確かめる

```bash
argo submit -n mlops --from workflowtemplate/mcap-convert-spark -p compare=false --wait
APP=$(kubectl -n mlops get sparkapplication --sort-by=.metadata.creationTimestamp -o name | tail -1 | cut -d/ -f2)
kubectl -n mlops logs "$APP-driver" | grep -E "変換するセッションはありません|変換結果"
```

期待される出力:

```
… 変換するセッションはありません
… 変換結果: {"converted": 0, "skipped": N, "quarantined": {}, "failed": {}}
```

Ray 版と違い、未処理が 0 件でも SparkApplication（driver 1 + executor 2）は立ち上がります（立ち上げて、何もせずに終わる）。
この「何もしない実行」にかかる時間も、比較表に書きます。

## 8. 記録する

次の値を [docs/ray-vs-spark.md](../ray-vs-spark.md) の表と notes に書きます:

```bash
# 所要時間（ワークフローの各ステップ）と、Kueue で待った時間
argo get -n mlops "$WF" -o json | python3 -c "import json,sys; w=json.load(sys.stdin); [print(n['displayName'], n.get('startedAt'), n.get('finishedAt')) for n in w['status']['nodes'].values() if n['type'] in ('Pod','Steps')]"
# zsh では [?…] がファイル名の展開とみなされるので、引数ごと ' ' で囲む
kubectl -n mlops get workload -o 'custom-columns=NAME:.metadata.name,CREATED:.metadata.creationTimestamp,ADMITTED:.status.conditions[?(@.type=="Admitted")].lastTransitionTime' | grep spark
# 出力の大きさ（Ray 版と Spark 版）
aws s3 ls s3://derived/telemetry/ --recursive --summarize | tail -2
aws s3 ls s3://derived/spark/telemetry/ --recursive --summarize | tail -2
aws s3 ls s3://derived/frames/ --recursive --summarize | tail -2
aws s3 ls s3://derived/spark/frames/ --recursive --summarize | tail -2
```

Ray 版の値は、同じ日に `argo submit -n mlops --from workflowtemplate/mcap-convert -p force=true` を流して取ると揃います（全セッションを変換し直す）。

## よくあるエラーと対処

| 症状 | 原因と対処 |
|---|---|
| Workload が作られず、driver の Pod がすぐ動く | Kueue の Spark 連携が無効。手順 1（機能フラグと frameworks の両方）。Kueue を入れ直したら、`kubectl -n kueue-system rollout restart deploy/kueue-controller-manager` |
| SparkApplication が `SUSPENDED` のまま、Workload も無い | Kueue が SparkApplication を触る権限が足りない（finalizers など）。`kubectl -n kueue-system logs deploy/kueue-controller-manager | grep -i spark` で forbidden を探す |
| driver の Pod が `Pending` のまま 10 分たって止められる（`PodsReadyTimeout`） | Pod を置けるノードが無い。Pod の CPU の requests を 1 CPU 未満にする（テンプレートは 500m）。メモリは Pod ごとに memory + memoryOverhead（driver 1152Mi、executor 1792Mi） |
| `SUBMISSION_FAILED` | spark-submit 自体の失敗。`kubectl -n mlops describe sparkapplication <名前>` の Events。イメージの取得の失敗（`ghcr-pull`）や、ServiceAccount `spark-operator-spark` が無い（手順 2）など |
| driver のログに `ClassNotFoundException: …S3AFileSystem` / `…analyticsaccelerator…` | イメージに S3 用の jar が無い。手順 4 のイメージ（Dockerfile で hadoop-aws・AWS SDK・analytics-accelerator を入れている）を使っているか |
| driver のログに `AccessDenied` / `403` | Secret `pipeline-s3-credentials` が driver / executor に渡っていない（`envFrom`）、または pipeline ユーザーに raw の読み取り・derived の書き込みの権限が無い |
| driver のログに `UnknownHostException` / `Connection refused`（S3） | `s3-endpoint` パラメータの値が違う（ConfigMap `pipeline-s3` の `AWS_ENDPOINT_URL` と同じにする） |
| executor が `OOMKilled`（driver のログに `exit code 137` / `OOM is detected`） | Python の分（memoryOverhead）が足りない。テンプレートの executor の `memoryOverhead` を上げる（今は 1024m。512m では足りなかった。枠は data-processing の 5.5Gi） |
| 書き込みが `AWSStatus500Exception` / `InternalError` で失敗し、SeaweedFS のログに `No writable volumes and no free volumes left` | SeaweedFS の volume の枠（`maxVolumes`）を使い切った。手順 0 で 128 に上げる。`kubectl -n storage exec deploy/seaweedfs-all-in-one -- wget -qO- http://localhost:9333/dir/status` の `Free` で空きを見る |
| `PathOutputCommitter does not support dynamicPartitionOverwrite` | 古いイメージ（dynamic overwrite で書く版）。手順 4 のイメージを作り直す |
| compare で「違う」が出る | どのセッション・データセットかが表に出る。Ray 版を作り直した（`force=true`）後に Spark 版が古いままなら、Spark 版も `force=true` で作り直す |
| compare が `PARQUET_COLUMN_DATA_TYPE_MISMATCH`（timestamp） | Spark 版の出力の時刻が INT96 で書かれている（古い版の Spark 版の出力）。`force=true` で作り直す |
| s3://derived/spark に 0 バイトの `…/date=…/` が増える | S3A がディレクトリの印を作るため（害は無い。Spark・DuckDB は読み飛ばす） |
