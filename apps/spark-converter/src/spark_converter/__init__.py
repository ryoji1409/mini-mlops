"""MCAP → Parquet 変換器の Spark 版（Ray Data 版 apps/converter との比較用）。

raw ゾーン（s3a://raw）の MCAP を Spark の binaryFile で読み、変換器と同じ列の Parquet を
s3a://derived/spark に Spark の DataFrame の書き込みで書く。
"""

from importlib.metadata import PackageNotFoundError, version

SPARK_CONVERTER_NAME = "mini-mlops-spark-converter"

try:
    # バージョンは pyproject.toml の version を唯一の正とする（イメージのタグも同じ値）
    SPARK_CONVERTER_VERSION = version("spark-converter")
except PackageNotFoundError:  # パッケージとしてインストールせずに動かした場合
    SPARK_CONVERTER_VERSION = "0.0.0+unknown"
