"""小さなファイル（metadata.json・マニフェスト・隔離記録）を、Spark の中の Hadoop FileSystem API で読み書きする。

なぜ pyarrow や boto3 ではなく Hadoop FileSystem API を使うか:
- S3 の接続先・認証の設定を、Spark の設定（spark.hadoop.fs.s3a.*）の 1 か所にまとめるため。
  Parquet の読み書き（DataFrame）と同じ設定で、同じ s3a:// の URI が使える
- EMR などのマネージドサービスでも、同じコードで動く（そこでは Spark の設定や IAM ロールが S3 につなぐ）
- ローカルのディレクトリ（file://）も同じコードで扱える（テストはローカルで動かす）

Python から Java の API を呼ぶのは、PySpark が持っている橋渡し（py4j）を使う。driver の上でだけ使う
（executor の中では SparkSession が無いので使えない。executor はファイルを直接触らない）。
"""

from __future__ import annotations

import json
from typing import Any

from pyspark.sql import SparkSession


class HadoopStore:
    """root_uri（例: s3a://derived/spark、file:///tmp/x）の下のファイルを、root からの相対パスで扱う。"""

    def __init__(self, spark: SparkSession, root_uri: str) -> None:
        self.root_uri = root_uri.rstrip("/")
        self._jvm = spark.sparkContext._jvm
        self._conf = spark.sparkContext._jsc.hadoopConfiguration()
        root = self._path("")
        self._fs = root.getFileSystem(self._conf)
        # 一覧で返ってくるパスは「正規化された形」（file:///x は file:/x になる）なので、相対パスにするときの基準も正規化しておく
        self._qualified_root = self._fs.makeQualified(root).toString().rstrip("/")

    def _path(self, rel: str) -> Any:
        return self._jvm.org.apache.hadoop.fs.Path(self.uri_of(rel) if rel else self.root_uri)

    def uri_of(self, rel: str) -> str:
        """相対パス → 記録に使う URI。"""
        return f"{self.root_uri}/{rel}" if rel else self.root_uri

    def exists(self, rel: str) -> bool:
        return bool(self._fs.exists(self._path(rel)))

    def read_bytes(self, rel: str) -> bytes:
        stream = self._fs.open(self._path(rel))
        try:
            return bytes(self._jvm.org.apache.commons.io.IOUtils.toByteArray(stream))
        finally:
            stream.close()

    def write_bytes(self, rel: str, data: bytes) -> None:
        """上書きで書く。S3 では閉じたときに 1 つのオブジェクトとして置かれる（途中までのファイルは見えない）。"""
        stream = self._fs.create(self._path(rel), True)
        try:
            stream.write(bytearray(data))
        finally:
            stream.close()

    def read_json(self, rel: str) -> dict[str, Any] | None:
        """JSON を読む。ファイルが無いときは None。"""
        if not self.exists(rel):
            return None
        return json.loads(self.read_bytes(rel))

    def write_json(self, rel: str, obj: dict[str, Any]) -> None:
        self.write_bytes(rel, (json.dumps(obj, ensure_ascii=False, indent=2) + "\n").encode())

    def delete(self, rel: str, recursive: bool = False) -> None:
        """消す。無くてもエラーにしない。"""
        self._fs.delete(self._path(rel), recursive)

    def list_files(self, rel_dir: str, suffix: str = "", recursive: bool = True) -> list[str]:
        """rel_dir の下のファイルの相対パス（並べ替え済み）。ディレクトリが無ければ空。"""
        return sorted(self.file_sizes(rel_dir, suffix, recursive))

    def file_sizes(self, rel_dir: str, suffix: str = "", recursive: bool = True) -> dict[str, int]:
        """rel_dir の下のファイルの相対パス → 大きさ（バイト）。ディレクトリが無ければ空。"""
        if not self.exists(rel_dir):
            return {}
        it = self._fs.listFiles(self._path(rel_dir), recursive)
        found: dict[str, int] = {}
        while it.hasNext():
            status = it.next()
            rel = status.getPath().toString().removeprefix(self._qualified_root).lstrip("/")
            if rel.endswith(suffix):
                found[rel] = int(status.getLen())
        return found
