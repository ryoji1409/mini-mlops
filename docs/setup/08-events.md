# フェーズ 8: Argo Events によるイベント駆動の変換

raw に `metadata.json` がアップロードされたら、そのデバイスの変換（WorkflowTemplate `mcap-convert`）を **自動で起動** するようにします。
これまでは `argo submit` を手で実行していました。

**なぜ**: 将来の構成でも同じ仕組み（イベントを受けてワークフローを起動する部分）を使えるかを見極めるためです。
この環境の S3（SeaweedFS 4.52）は、S3 API のイベント通知（バケット通知）にまだ対応していません。
そこで、入口だけを SeaweedFS の filer（ファイル管理部）の webhook 通知にし、EventBus から先は将来と同じ形で作ります。
どこが変わり、どこが変わらないかは、手順 9 の対応表にまとめます。

```
host: scripts/upload-raw.sh（MCAP → metadata.json の順に PUT）
   │
SeaweedFS の filer（storage）── webhook 通知（/buckets/raw/ 配下の作成・上書き、Bearer トークン付き）──▶
   │
EventSource raw-uploads（webhook 型、mlops）──▶ EventBus default（NATS JetStream 1 台、mlops）──▶ Sensor raw-uploaded（mlops）
                                                                                              │ 絞り込み: キーが …/metadata.json で終わる
                                                                                              │ 取り出し: キーの device=<id>
                                                                                              ▼
                                                                        Workflow mcap-convert-event-…（device-id=<id>）
                                                                                              │ デバイスごとの mutex で、同じデバイスは 1 本ずつ
                                                                                              ▼
                                                                                    RayJob（Kueue のキュー）
```

| 部品 | 置き場所 | ファイル |
|---|---|---|
| Argo Events の controller | Namespace `argo-events` | [platform/values/argo-events.yaml](../../platform/values/argo-events.yaml)（Helmfile の `argo-events`） |
| EventBus・EventSource・Sensor とその権限 | Namespace `mlops` | [platform/manifests/events/](../../platform/manifests/events/README.md) |
| filer の通知設定 | Namespace `storage`（SeaweedFS） | [platform/values/seaweedfs.yaml](../../platform/values/seaweedfs.yaml)（`WEED_NOTIFICATION_WEBHOOK_*`） |

**確かめること**:

1. 1 セッションをアップロードすると、そのデバイスの `mcap-convert` が自動で起動し、Trino の件数がそのセッションの分だけ増える（validate も OK）
2. 同じ `metadata.json` を上げ直すと、もう一度起動するが、変換はスキップされて件数は変わらない
3. 複数デバイス × 複数セッションをまとめてアップロードすると、同じデバイスは 1 本ずつ動き、全部変換される（重複した起動は空振りで終わる）
4. 受け口（EventSource）が止まっている間のアップロードは失われる。Sensor が止まっている間のイベントは EventBus に残り、Sensor が戻ると届く

## 前提

- フェーズ 7 まで終わっている（変換が Iceberg の表に書き、Trino で数えられる）
- zsh で、手順のコマンドを行末のコメント（`# …`）ごと貼るときは、先に `setopt interactivecomments` を実行しておく
  （既定の zsh は対話中の `#` をコメントとして扱わず、`grep: #: No such file or directory` などになる。`~/.zshrc` に書いておくと毎回不要）
- ホストのシェルで `.env` を読み込み（`set -a; source .env; set +a`）、S3 の port-forward（`localhost:8333`）が動いている
- メモリ: Argo Events 一式で約 0.8GB（controller 256Mi、EventBus 約 320Mi、EventSource 128Mi、Sensor 128Mi。limits の合計）
- **イベント駆動を有効にしている間は、全デバイスの変換（`device-id` を空にした `mcap-convert`）を手で投げない**。
  全デバイスの実行とデバイス指定の実行は別のロックになり、同じセッションを取り合うことがある（[pipelines/README.md](../../pipelines/README.md)）

## 1. 何が起きるかの確認（読むだけ）

```bash
argo -n mlops template get mcap-convert | head -5     # WorkflowTemplate が登録済みであること
kubectl -n storage get deploy seaweedfs-all-in-one   # SeaweedFS が動いていること
```

## 2. トークンを作り、Secret を mlops と storage に作る

filer → EventSource の通知に付ける Bearer トークンです。`.env` に足して、値を決めます（`.env` はコミットされません）。

```
EVENTS_WEBHOOK_TOKEN=
```

```bash
openssl rand -hex 32     # この出力を .env の EVENTS_WEBHOOK_TOKEN= の後ろに貼る

# .env を読み込み直し、値が入っていることを確かめる（空のまま Secret を作ると、通知がすべて 401 で断られる）
set -a; source .env; set +a
[ -n "$EVENTS_WEBHOOK_TOKEN" ] && echo "OK  EVENTS_WEBHOOK_TOKEN" || echo "空  EVENTS_WEBHOOK_TOKEN ← .env に書いてから、もう一度 source する"

# 同じ値を 2 か所に作る（EventSource が mlops で、SeaweedFS が storage で読む）
for ns in mlops storage; do
  kubectl -n "$ns" create secret generic events-webhook-token \
    --from-literal=token="$EVENTS_WEBHOOK_TOKEN" --dry-run=client -o yaml | kubectl apply -f -
done

# 値の長さだけ表示する（中身は出さない）。どちらも 64 であること
for ns in mlops storage; do
  echo "$ns $(kubectl -n "$ns" get secret events-webhook-token -o jsonpath='{.data.token}' | base64 -d | wc -c)"
done
```

## 3. Argo Events の controller を入れる

```bash
helmfile -f platform/helmfile.yaml apply --selector name=argo-events
kubectl -n argo-events get pods
# 設定の検証に失敗すると、controller は起動してすぐ終わる（CrashLoopBackOff）。ログの最初で確かめる
kubectl -n argo-events logs deploy/argo-events-controller-manager | head -5
kubectl get crd | grep argoproj.io | grep -E 'eventbus|eventsources|sensors'
```

期待される出力（controller が Running、CRD が 3 つ）:

```
NAME                                             READY   STATUS    RESTARTS   AGE
argo-events-controller-manager-…                 1/1     Running   0          …
eventbus.argoproj.io                             …
eventsources.argoproj.io                         …
sensors.argoproj.io                              …
```

## 4. EventBus・EventSource・Sensor を入れる

admission webhook（書式の検証）を入れていないので、先にサーバー側の dry-run で確かめてから適用します。

```bash
kubectl apply -k platform/manifests/events --dry-run=server
kubectl apply -k platform/manifests/events

kubectl -n mlops get eventbus,eventsource,sensor
kubectl -n mlops get pods -l 'controller in (eventbus-controller,eventsource-controller,sensor-controller)'
kubectl -n mlops get pvc | grep eventbus
```

期待される出力（EventBus の Pod は 3 コンテナ、PVC 1Gi が Bound）:

```
NAME                                 AGE
eventbus.argoproj.io/default         …
NAME                                       AGE
eventsource.argoproj.io/raw-uploads        …
NAME                                  AGE
sensor.argoproj.io/raw-uploaded       …

NAME                                          READY   STATUS    RESTARTS   AGE
eventbus-default-js-0                         3/3     Running   0          …
raw-uploads-eventsource-…                     1/1     Running   3          …
raw-uploaded-sensor-…                         1/1     Running   4          …

eventbus-default-js-vol-eventbus-default-js-0   Bound   …   1Gi   RWO   longhorn   …
```

初めて入れたときは、EventSource と Sensor が数回再起動します（RESTARTS が 3〜4。2026-12-18 の実行で確認）。
3 つを同時に適用するので、EventBus の Service（`eventbus-default-js-svc`）ができる前に起動し、
接続先が見つからずに終わる（ログに `lookup eventbus-default-js-svc.mlops.svc … no such host`）ためです。
EventBus の Pod が Running になれば、自動で起動し直して動き始めます。ログで確かめます。

```bash
kubectl -n mlops logs -l sensor-name=raw-uploaded --tail=20 | grep -o '"msg":"[^"]*"'
```

期待される出力（最後に、EventBus のイベントの購読を始めている）:

```
"msg":"Connected to NATS Jetstream server."
…
"msg":"Subscribing to subject default.raw-uploads.raw with durable name group-…"
```

## 5. 偽のイベントで Sensor を確かめる（SeaweedFS はまだ触らない）

filer の通知と同じ形の本文（[testdata/](../../platform/manifests/events/testdata/)）を、手で EventSource に送ります。
`ok-*` の 2 個だけがワークフローを作り、`ng-*` の 4 個（MCAP、マルチパートの一時ファイル、derived、削除）は作らないことを確かめます。

**注意**: `ok-*` は実在するデバイス `dev-001` の変換を起動します。処理済みなら、全部スキップして 1〜2 分で終わります。

```bash
kubectl -n mlops port-forward svc/raw-uploads-eventsource-svc 12000:12000 &

# トークン無し → 401（断られる）
curl -s -o /dev/null -w '%{http_code}\n' -X POST http://localhost:12000/raw -d @platform/manifests/events/testdata/ok-create.json

# 6 個を送る（どれも 200 が返る。絞り込みは EventSource ではなく Sensor で行う）
for f in platform/manifests/events/testdata/*.json; do
  printf '%-18s ' "$(basename "$f")"
  curl -s -o /dev/null -w '%{http_code}\n' -X POST http://localhost:12000/raw \
    -H "Authorization: Bearer $EVENTS_WEBHOOK_TOKEN" -H 'Content-Type: application/json' -d @"$f"
done

sleep 10
argo -n mlops list -l mini-mlops/triggered-by=argo-events
argo -n mlops get @latest | grep -E 'Name:|device-id'
```

期待される出力（トークン無しは 401。ワークフローは 2 本、device-id は dev-001。MESSAGE の文言は版によって少し違う）:

```
401
ng-delete.json     200
ng-derived.json    200
ng-mcap.json       200
ng-uploads.json    200
ok-create.json     200
ok-update.json     200

NAME                       STATUS      AGE   DURATION   PRIORITY   MESSAGE
mcap-convert-event-…       Running     …
mcap-convert-event-…       Pending     …                           Waiting for mlops/Mutex/mcap-convert-dev-001 lock. …
```

2 本目は、1 本目が終わるまでデバイスのロックを待ちます。終わったら、どちらも Succeeded になることを確かめます。
Sensor が何を通し、何を落としたかは Sensor のログで見られます。

```bash
kubectl -n mlops logs -l sensor-name=raw-uploaded --tail=50 | grep -iE 'trigger|filter|dependency'
```

## 6. SeaweedFS に通知を設定する（再起動が入る）

**SeaweedFS の Pod が再起動するので、その間（数十秒〜1 分程度）S3 が止まります。** 変換・学習などのワークフローが動いていないときに行います。

```bash
argo -n mlops list --running      # 動いているワークフローが無いこと
helmfile -f platform/helmfile.yaml diff --selector name=seaweedfs     # 差分が WEED_NOTIFICATION_WEBHOOK_* の環境変数だけであること
helmfile -f platform/helmfile.yaml apply --selector name=seaweedfs
kubectl -n storage rollout status deploy/seaweedfs-all-in-one --timeout=5m
kubectl -n storage logs deploy/seaweedfs-all-in-one | grep -i 'notification'
```

期待される出力（filer が webhook の通知を使い始めた）:

```
… Configure notification message queue for webhook
```

止まっていた時間（`rollout status` が戻るまで）を記録します。
**S3 の port-forward（8333）は Pod が変わると切れるので、手順 7 の前に必ず張り直します**
（張り直さないと、手順 7 のアップロードが `Could not connect to the endpoint URL` で失敗する）。

```bash
kubectl -n storage port-forward svc/seaweedfs-all-in-one 8333:8333 &
```

## 7. 本物のアップロードで確かめる

既存のデバイスと重ならない番号（`dev-801` 以降）で、新しいセッションを作ってアップロードします。

### 確認 1: 1 セッション → 自動で変換される

```bash
(cd apps/mcap-generator && uv run mcap-generate --devices 1 --sessions-per-device 1 --first-device 801 --seed 801 --out ../../output/events1)
scripts/upload-raw.sh output/events1

sleep 15
argo -n mlops list -l mini-mlops/triggered-by=argo-events | head -3     # 新しい mcap-convert-event-… が 1 本
argo -n mlops get @latest | grep -E 'device-id|Status'                    # device-id=dev-801、最後は Succeeded
```

変換が終わったら、Trino で件数を確かめます（フェーズ 7 の手順 8 と同じ数え方。dev-801 の行が増えている）。

```bash
kubectl -n lakehouse exec deploy/trino-coordinator -- trino --execute \
  "SELECT device_id, count(*) FROM iceberg.telemetry.imu WHERE device_id = 'dev-801' GROUP BY 1"
```

### 確認 2: 上げ直し → 起動するが、変換はスキップ

`upload-raw.sh` は同じ内容のファイルを上げ直さない（スキップする）ので、`metadata.json` だけを直接置き直します（filer では update のイベントになる）。

```bash
M=$(find output/events1 -name metadata.json | head -1)
K=${M#output/events1/}
# upload-raw.sh と同じく sha256 のメタデータと Content-Type を付ける（付けないと、後で upload-raw.sh がこのキーを「別の内容」とみなして止まる）
aws s3 cp "$M" "s3://raw/$K" --only-show-errors \
  --metadata "sha256=$(shasum -a 256 "$M" | cut -d' ' -f1)" --content-type application/json

sleep 15
argo -n mlops get @latest | grep -E 'device-id|Status'     # dev-801 のワークフローがもう 1 本、Succeeded
# discover の出力 pending（未処理のセッション数）が 0 で、convert が Skipped であること
kubectl -n mlops get workflow "$(argo -n mlops list -l mini-mlops/triggered-by=argo-events -o name | head -1)" -o json \
  | python3 -c "import json,sys; [print(n['displayName'], n['phase'], [p.get('value') for p in (n.get('outputs') or {}).get('parameters', []) if p['name'] == 'pending']) for n in json.load(sys.stdin)['status']['nodes'].values() if n.get('type') in ('Pod', 'Skipped')]"
```

期待される出力（順不同）:

```
discover Succeeded ['0']
convert Skipped []
validate Succeeded []
```

Trino の dev-801 の件数が、確認 1 と同じであることを確かめます。

### 確認 3: まとめてアップロード

3 デバイス × 2 セッション = 6 セッションを一度に上げます。イベントは 6 個、ワークフローも 6 本できます。
同じデバイスの 2 本目はロックを待ち、動いたときには 1 本目が変換し終えているので空振りになります。

```bash
(cd apps/mcap-generator && uv run mcap-generate --devices 3 --sessions-per-device 2 --first-device 802 --seed 802 --out ../../output/events3)
scripts/upload-raw.sh output/events3

watch -n 10 'argo -n mlops list -l mini-mlops/triggered-by=argo-events | head -8'   # 全部 Succeeded になったら Ctrl-C
```

記録すること: ワークフローの本数（6）、そのうち空振り（変換したセッション 0 件）の本数、最初の起動から全部終わるまでの時間。

**今の設定では、別々のデバイスの変換も 1 本ずつ動きます**（Kueue の `data-processing` は training の枠を借りない）。
待っている RayJob は `Suspended` になり、Ray の Pod は作られません。

この設定にしたのは、2026-12-18 の実行で次のことが起きたためです（当時は training の枠を借りて 2 本同時に動けた）。
**別々のデバイスの変換が同時に動くと、ノードの CPU が足りなくなることがあります**。
Kueue は枠（CPU の合計）を見て 2 つの RayJob を受け入れますが、各ノードの空きが Ray の worker の要求（CPU 0.5）に満たないと、
2 つの Ray クラスタがどちらも head だけで止まり、互いに空きを待ち続けます。次のように見えたら、この状態です。

```bash
kubectl -n mlops get pods | grep -E 'mcap-convert-.*-(head|worker)'   # worker が Pending のまま数分たつ
kubectl -n mlops describe pod <Pending の worker> | tail -3              # Insufficient cpu
```

抜けるには、片方のデバイスの変換を止めます。**ワークフローを止めるだけでは RayJob は消えない**ので、RayJob も消します
（消さないと、空きができたときに RayJob が動き出し、同じデバイスの次のワークフローの変換と重なる）。

```bash
argo -n mlops stop <止めるワークフロー>
kubectl -n mlops get rayjobs -o 'custom-columns=NAME:.metadata.name,OWNER:.metadata.ownerReferences[0].name'   # そのワークフローの RayJob を探す
kubectl -n mlops delete rayjob <その RayJob>
```

止めたデバイスのセッションは、そのデバイスで待っているワークフローが変換します（待っているものが無ければ、デバイスを指定して手で submit する）。
Trino の dev-802〜804 の件数が、それぞれ 2 セッション分あることを確かめます。

### 確認 4: 止まっている間のアップロード

**(a) 受け口（EventSource）を止める → 失われる**

filer は送れなければ数回（設定は 3 回）やり直し、それでも駄目なら諦めます（dead letter としてログに残る）。
2026-12-18 の実行では、アップロードから約 11 秒で諦めた（16:48:55・59・49:06 の 3 回失敗 → dead letter）。

```bash
kubectl -n mlops delete eventsource raw-uploads          # 受け口を消す（後で apply し直す）
(cd apps/mcap-generator && uv run mcap-generate --devices 1 --sessions-per-device 1 --first-device 805 --seed 805 --out ../../output/events4a)
scripts/upload-raw.sh output/events4a

sleep 30                                                 # filer のやり直しが尽きるのを待つ（実際は 10 秒ほどで諦める）
kubectl -n storage logs deploy/seaweedfs-all-in-one --since=5m | grep -iE 'metadata.json|dead letter' | cut -c1-160   # 送れなかったログと、諦めた印
kubectl apply -k platform/manifests/events               # 受け口を戻す
sleep 30
argo -n mlops list -l mini-mlops/triggered-by=argo-events | head -3   # dev-805 のワークフローは作られていない
```

取りこぼしたセッションは、デバイスを指定して手で変換して拾います。

```bash
argo submit -n mlops --from workflowtemplate/mcap-convert -p device-id=dev-805 --watch
```

**(b) Sensor を止める → EventBus に残り、戻ると届く**

```bash
kubectl -n mlops delete sensor raw-uploaded
(cd apps/mcap-generator && uv run mcap-generate --devices 1 --sessions-per-device 1 --first-device 806 --seed 806 --out ../../output/events4b)
scripts/upload-raw.sh output/events4b

sleep 30
kubectl apply -k platform/manifests/events               # Sensor を戻す
sleep 30
argo -n mlops list -l mini-mlops/triggered-by=argo-events | head -3   # dev-806 のワークフローが作られている
```

記録すること: (a) で filer がやり直した回数と諦めるまでの時間、(b) で Sensor を戻してからワークフローができるまでの時間。

## 8. 片付け（確認用のデータ）

確認で作ったセッション（dev-801〜806）は、raw・derived・Iceberg の表に残ります。残しておいても害はありません。
**消す場合は、消す範囲を確かめてから行います**（raw の削除は元に戻せません）。

```bash
aws s3 ls s3://raw/ | grep -E 'device=dev-80[1-6]/'      # 消す前に確かめる
```

## 9. 将来の S3 のイベントとの対応表

将来、S3 API のイベント通知（バケット通知をキューに送り、キューから読む構成）に替えるときに、どこが変わるかをまとめます。

| 部分 | この環境 | 将来の S3 のイベント | 変わるか |
|---|---|---|---|
| 通知を出す側 | SeaweedFS の filer の webhook 通知（`WEED_NOTIFICATION_WEBHOOK_*`） | ストレージのバケット通知の設定（作成のイベントをキューへ） | **変わる** |
| 受け口（EventSource） | webhook 型（`eventsource-raw-uploads.yaml`） | キューから読む型 | **変わる**（ファイルごと差し替え） |
| 絞り込み（Sensor の `filters`） | `body.key`（`/buckets/raw/…` で始まる）、`body.event_type` が create / update | `body.Records.0.s3.object.key`（バケット名を含まない）、`body.Records.0.eventName` が `ObjectCreated:` で始まる | **変わる**（2 行） |
| 取り出し（Sensor の `dataTemplate`） | `.Input.body.key` | `.Input.body.Records.0.s3.object.key` | **変わる**（1 行） |
| EventBus | NATS JetStream | 同じ | 変わらない |
| 起動（Sensor の Trigger） | Workflow を作る（`workflowTemplateRef: mcap-convert`、device-id） | 同じ | 変わらない |
| 重複・同時実行 | デバイスごとの mutex、変換は冪等 | 同じ | 変わらない |
| キュー・変換器 | Kueue、mcap-convert、変換器 | 同じ | 変わらない |

届き方の違い（確認 4 で観察する）:

| | この環境（filer の webhook） | 将来（キュー） |
|---|---|---|
| 受け口が止まっているとき | 数回やり直して諦める → **失われる** | キューに残り、受け口が戻ると届く |
| Sensor が止まっているとき | EventBus に残り、戻ると届く（72 時間まで） | 同じ |
| 同じイベントが 2 回届く | 起こりうる（やり直し） | 起こりうる（少なくとも 1 回の配送） |

どちらの構成でも、取りこぼしに備えて「raw にあって、変換済みの印（マニフェスト）が無いセッション」を定期的に拾う仕組みを
別に持つのが安全です（このフェーズでは、手での拾い方まで）。

## 10. 記録する

`notes/progress.md` に、確認 1〜4 の結果（ワークフローの名前・本数・空振りの数・時間、S3 が止まった時間、filer のやり直しのログ）を書きます。

## よくあるエラーと対処

| 症状 | 原因 | 対処 |
|---|---|---|
| 手順 4 で EventSource / Sensor が数回再起動する。ログに `no such host`（`eventbus-default-js-svc`） | EventBus の Service ができる前に起動した（同時に適用したため） | EventBus の Pod が Running になれば自動で直る。再起動が続くときは `kubectl -n mlops get eventbus default -o yaml` の status を見る |
| 手順 3 で controller が `CrashLoopBackOff`、ログに `Global configuration file validation failed` | controller の設定の版一覧（nats / jetstream）のどちらかが空 | `platform/values/argo-events.yaml` の `configs.nats.versions` と `configs.jetstream.versions` に 1 組ずつあることを確かめる（v1.9.11 は使わない NATS Streaming の版も 1 つ要る） |
| 手順 5 の偽の POST が全部 401 | トークンが違う（Secret を作った後に `.env` を変えた、`source` し忘れ） | 手順 2 をやり直し、EventSource の Pod を消して作り直させる（`kubectl -n mlops delete pod -l eventsource-name=raw-uploads`） |
| SeaweedFS の Pod が `CreateContainerConfigError` | Secret `events-webhook-token` が storage に無い | 手順 2 で storage にも作る |
| アップロードしてもワークフローができない。filer のログに 401 | storage と mlops のトークンが違う | 手順 2 の長さの確認をやり直し、同じ値で作り直してから SeaweedFS の Pod を再起動する（S3 が止まる） |
| filer のログに `Configure notification message queue for webhook` が出ない | 通知の環境変数が Pod に入っていない | `kubectl -n storage get deploy seaweedfs-all-in-one -o yaml \| grep WEED_NOTIFICATION` で確かめ、無ければ手順 6 をやり直す |
| EventBus の Pod が `Pending` | PVC が Longhorn に置けない（ノードのディスクの空き） | `kubectl -n mlops describe pvc` で理由を見る。フェーズ 0 のよくあるエラーを参照 |
| Sensor のログに `forbidden: … cannot create resource "workflows"` | Sensor の ServiceAccount の権限が無い | `kubectl apply -k platform/manifests/events` で `sensor-rbac.yaml` が入っているか確かめる |
| まとめてアップロードした後、Ray の worker が `Pending`（`Insufficient cpu`）のまま進まない | Kueue が複数の RayJob を受け入れたが、どのノードにも worker を置く CPU の空きが無い | 手順 7 の確認 3 のとおり、片方のワークフローを止め、その RayJob も消す |
| 同じデバイスのワークフローが並んで変換している | 全デバイスの実行（device-id 空）を手で投げた | 前提のとおり、イベント駆動の間は全デバイスの実行を投げない。並んでしまったら、終わるのを待って validate で確かめる |
