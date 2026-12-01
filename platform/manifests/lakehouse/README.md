# platform/manifests/lakehouse — Iceberg の部品のうち Helm を使わないもの（フェーズ 7）

## これは何か

| ファイル | 中身 |
|---|---|
| `namespace.yaml` | Namespace `lakehouse`（PostgreSQL・Polaris・Trino を置く） |
| `postgres.yaml` | Apache Polaris が自分のデータを置く PostgreSQL 17（StatefulSet 1、Longhorn の PVC 2Gi、256Mi）と、初回起動時に `polaris_schema` を作る SQL |
| `polaris-bootstrap-job.yaml` | Polaris の初期化（realm `POLARIS` と root の資格情報を DB に作る）の Job。**kustomization には入れていない**（1 回だけ手で apply する） |

Polaris と Trino は Helmfile（`platform/values/polaris.yaml`・`trino.yaml`）。Secret（DB のパスワード・Polaris の root・S3 のキー）は秘密情報なので、
ここには置かず手順書で作ります。

## 実行手順

[docs/setup/07-iceberg.md](../../../docs/setup/07-iceberg.md) の手順 1〜3。

```bash
kubectl apply -k platform/manifests/lakehouse                       # Namespace と PostgreSQL（Secret polaris-db を先に作る）
kubectl apply -f platform/manifests/lakehouse/polaris-bootstrap-job.yaml   # 初期化（1 回だけ）
```

## 動作確認コマンド

```bash
kubectl -n lakehouse get statefulset,pod,pvc
kubectl -n lakehouse exec postgres-0 -- psql -U polaris -d polaris -c '\dn'     # polaris_schema がある
kubectl -n lakehouse logs job/polaris-bootstrap | tail -2                        # Bootstrap completed successfully.
```

## よくあるエラーと対処

| 症状 | 原因と対処 |
|---|---|
| postgres の Pod が `CreateContainerConfigError` | Secret `polaris-db` が無い（手順書 07 の手順 1） |
| 初期化の Job が `no schema has been selected to create in` | `polaris_schema` が無い。初回起動時の SQL は、PVC が空のときにしか流れない。`kubectl -n lakehouse exec postgres-0 -- psql -U polaris -d polaris -c 'CREATE SCHEMA IF NOT EXISTS polaris_schema'` |
| PostgreSQL のパスワードを変えたのに Polaris がつながらない | パスワードは PVC が空のとき（初回）にだけ設定される。Secret だけ変えても DB の中は変わらない。`ALTER USER polaris PASSWORD '…'` で合わせる |
