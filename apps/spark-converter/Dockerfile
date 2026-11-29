# MCAP → Parquet 変換器の Spark 版のコンテナイメージ。
# クラスタでは Kubeflow Spark Operator の SparkApplication（driver / executor）と、Argo の照合ステップ（local モード）で使う。
#
# ベースは Apache Spark 公式のイメージ（Spark 4.2.1・Java 21・Ubuntu 22.04、amd64 / arm64）。
# これに次の 3 つを足す:
#   1. S3 を読み書きする Java の部品（hadoop-aws・AWS SDK v2・analytics-accelerator-s3。Spark の Hadoop 3.5.0 に合わせた版）と、
#      S3 用の書き込みの仕組み（committer）を Spark につなぐ spark-hadoop-cloud
#   2. Python 3.12（uv で入れる。Ubuntu 22.04 の Python は 3.10 なので、変換器と同じ 3.12 にそろえる）
#   3. 変換器（apps/converter）と、この Spark 版のコード
# PySpark はイメージの Spark 本体のもの（/opt/spark/python）を使い、PyPI からは入れない（同じものが 2 つ入らないように）。
#
# 同じリポジトリのライブラリ（apps/converter）を使うので、ビルドの起点（コンテキスト）は apps/ にする:
#   docker buildx build -f apps/spark-converter/Dockerfile apps                  # 実行用
#   docker buildx build -f apps/spark-converter/Dockerfile --target test apps    # テスト用（pytest 入り）
# ビルドと push の手順は docs/setup/02b-spark-convert.md（タグ = pyproject.toml の version）。

FROM ghcr.io/astral-sh/uv:0.13.8 AS uv

FROM apache/spark:4.2.1-scala2.13-java21-ubuntu AS base

COPY --from=uv /uv /usr/local/bin/uv

USER root

# 1. S3（s3a://）用の jar。sha256 を照合してから置く（Maven Central の sha1 と照らし合わせて求めた値）
ADD --checksum=sha256:66bd9eefb938b1a1657487324b63c13df2d8b17164a1dd24e0ef37b905bc5baa \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.5.0/hadoop-aws-3.5.0.jar /opt/spark/jars/
ADD --checksum=sha256:db4b55f24ad1b4e70f17eb1717a4de76a8dadc5a27d764be7c44ff67b2c1c677 \
    https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/2.35.4/bundle-2.35.4.jar /opt/spark/jars/
# hadoop-aws 3.5.0 が必須の依存として使う、AWS の S3 読み出しの部品（hadoop 3.5.0 が指定する版。無いと s3a の初期化で ClassNotFoundException）
ADD --checksum=sha256:4959a9747cbb479c73c3ffbcd479bee5b014f8b2880994585a8693fb9d24675e \
    https://repo1.maven.org/maven2/software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/1.3.1/analyticsaccelerator-s3-1.3.1.jar /opt/spark/jars/
# S3 に一時ディレクトリを経由せずに書くための部品（S3A の committer を Spark の書き込みにつなぐ。Apache Spark の一部、同じ版）
ADD --checksum=sha256:1d6381a496cd5b4c8e43de005357dd18e83e86d9dfe3527a25a61cf8647e244e \
    https://repo1.maven.org/maven2/org/apache/spark/spark-hadoop-cloud_2.13/4.2.1/spark-hadoop-cloud_2.13-4.2.1.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/hadoop-aws-3.5.0.jar /opt/spark/jars/bundle-2.35.4.jar /opt/spark/jars/analyticsaccelerator-s3-1.3.1.jar \
    /opt/spark/jars/spark-hadoop-cloud_2.13-4.2.1.jar

# 2. Python 3.12 と仮想環境（/opt/venv）。driver・executor の Python はどちらもこれを使う
ENV UV_NO_CACHE=1 \
    UV_PYTHON_INSTALL_DIR=/opt/uv-python \
    PYTHONUNBUFFERED=1 \
    TZ=UTC \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/venv/bin/python \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip \
    PATH=/opt/venv/bin:/opt/spark/bin:$PATH
RUN uv python install 3.12.16 && uv venv --python 3.12.16 /opt/venv

# 3. 依存パッケージ（コードより先に入れて、コードだけ変えたときはこの層をキャッシュから使う）。
#    ロックから書き出すときに、同じリポジトリのライブラリ（converter）と pyspark は外す
WORKDIR /app/spark-converter
COPY spark-converter/pyproject.toml spark-converter/uv.lock spark-converter/README.md ./
COPY converter/pyproject.toml converter/README.md ../converter/
RUN uv export --frozen --no-dev --no-emit-project --no-emit-local --no-emit-package pyspark --no-hashes -o /tmp/requirements.txt \
 && uv pip install --python /opt/venv/bin/python -r /tmp/requirements.txt \
 && rm /tmp/requirements.txt

# 4. 変換器と Spark 版の本体（依存はもう入っているので --no-deps。converter の依存の Ray は入らない）
COPY converter/src ../converter/src
COPY spark-converter/src ./src
RUN uv pip install --python /opt/venv/bin/python --no-deps ../converter . \
 && mkdir -p /opt/spark-converter \
 && printf 'import sys\n\nfrom spark_converter.cli import main\n\nsys.exit(main())\n' > /opt/spark-converter/main.py

# テスト用（pytest 入り）。tests/ と、ホストで作ったテスト用データ（SPARK_CONVERTER_FIXTURES）を使う
FROM base AS test
RUN uv export --frozen --only-group dev --no-emit-package pyspark --no-hashes -o /tmp/requirements-dev.txt \
 && uv pip install --python /opt/venv/bin/python -r /tmp/requirements-dev.txt \
 && rm /tmp/requirements-dev.txt
COPY spark-converter/tests ./tests
# spark ユーザーのホームは /nonexistent なので、一時ファイルの置き場を /tmp にする
ENV HOME=/tmp
USER spark
CMD ["python", "-m", "pytest", "-q", "-p", "no:cacheprovider"]

# 実行用（既定）
FROM base
ARG SPARK_CONVERTER_VERSION=unknown
ARG GIT_COMMIT=unknown
LABEL org.opencontainers.image.title="mini-mlops-spark-converter" \
      org.opencontainers.image.version="${SPARK_CONVERTER_VERSION}" \
      org.opencontainers.image.revision="${GIT_COMMIT}" \
      org.opencontainers.image.description="MCAP → Parquet 変換器の Spark 版（binaryFile + DataFrame の書き込み）"
ENV HOME=/tmp
USER spark
CMD ["spark-converter", "--help"]
