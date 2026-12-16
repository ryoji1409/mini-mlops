# manifests/events — Argo Events（フェーズ 8）

## これは何か

raw に `metadata.json` がアップロードされたら、そのデバイスの変換（WorkflowTemplate `mcap-convert`）を自動で起動するための、
Argo Events の部品です。すべて Namespace `mlops`（ワークフローと同じ場所）に置きます。controller は Helmfile の `argo-events`（Namespace `argo-events`）。

| ファイル | 中身 |
|---|---|
| `eventbus.yaml` | EventBus `default`。EventSource から Sensor へイベントを運ぶ。NATS JetStream 2.10.29 を 1 台、ストリームは Longhorn の PVC 1Gi に置き、72 時間残す |
| `eventsource-raw-uploads.yaml` | EventSource `raw-uploads`（webhook 型）。SeaweedFS の filer の通知を `http://raw-uploads-eventsource-svc.mlops.svc:12000/raw` で受ける。Bearer トークン（Secret `events-webhook-token`）が違えば 401 |
| `sensor-raw-uploaded.yaml` | Sensor `raw-uploaded`。キーが `/buckets/raw/device=…/date=…/session_id=…/metadata.json` の作成・上書きだけを通し、`device=<id>` を取り出して Workflow `mcap-convert-event-…` を作る（少なくとも 1 回の起動） |
| `sensor-rbac.yaml` | Sensor の ServiceAccount `events-sensor`。mlops の Workflow の作成・参照だけを許す |
| `testdata/*.json` | 確認用の POST の本文（filer の通知と同じ形）。`ok-*` はワークフローを作る、`ng-*` は作らない。クラスタには入れない |

Secret `events-webhook-token`（キー `token`）はここには含めません。`.env` の `EVENTS_WEBHOOK_TOKEN` から、mlops と storage の両方に手で作ります。

## 実行手順

[docs/setup/08-events.md](../../../docs/setup/08-events.md) の手順 2〜5。

```bash
kubectl apply -k platform/manifests/events --dry-run=server   # admission webhook を入れていないので、先に dry-run で確かめる
kubectl apply -k platform/manifests/events
```

## 動作確認コマンド

```bash
kubectl -n mlops get eventbus,eventsource,sensor
kubectl -n mlops get pods -l 'controller in (eventbus-controller,eventsource-controller,sensor-controller)'
argo -n mlops list -l mini-mlops/triggered-by=argo-events     # イベントから起動したワークフロー
kubectl -n mlops logs -l sensor-name=raw-uploaded --tail=50    # Sensor が通した・落としたイベント
```

期待される出力: EventBus の Pod `eventbus-default-js-0` が 3/3 Running、EventSource と Sensor の Pod が 1/1 Running。

## よくあるエラーと対処

| 症状 | 原因 | 対処 |
|---|---|---|
| 偽の POST が 401 | トークンが Secret と違う | 手順書の手順 2 をやり直し、EventSource の Pod を作り直させる |
| EventBus の Pod が Pending | PVC が Longhorn に置けない | `kubectl -n mlops describe pvc` で理由を見る |
| Sensor のログに `cannot create resource "workflows"` | `sensor-rbac.yaml` が入っていない | `kubectl apply -k` をやり直す |
| ワークフローができない（Sensor のログに何も出ない） | 絞り込みで落ちている（キーが `metadata.json` で終わらない、raw 以外のバケットなど） | EventSource のログには本文が出ないので、Sensor のログ（`kubectl -n mlops logs -l sensor-name=raw-uploaded`）で届いたイベントを見る。届いていなければ、filer のログ（`kubectl -n storage logs deploy/seaweedfs-all-in-one \| grep -i webhook`）で送ったかを見る |

将来の S3 のイベントの構成で変わるのは、`eventsource-raw-uploads.yaml`（ファイルごと）と、`sensor-raw-uploaded.yaml` の「★」の 2 か所だけです（手順書の手順 9）。
