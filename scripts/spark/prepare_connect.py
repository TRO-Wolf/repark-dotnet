"""Extract the official protocol from the PySpark distribution used by the client."""

from __future__ import annotations

from hashlib import sha256
from importlib.metadata import distribution
from pathlib import Path
from zipfile import ZipFile


def main() -> None:
    spark = distribution("pyspark")
    if spark.version != "4.3.0":
        raise SystemExit("Install pyspark[connect]==4.3.0")
    jar = Path(str(spark.locate_file("pyspark/jars/spark-connect_2.13-4.3.0.jar")))
    if sha256(jar.read_bytes()).hexdigest() != "a0903c95564f0f500bf697619445d0baa4c589074bd1f8dae17a3a1cf502198e":
        raise SystemExit("Unexpected Spark Connect jar digest")
    out = Path(__file__).resolve().parents[2] / "src/QEngine.Connect/obj/spark-protos/spark/connect"
    out.mkdir(parents=True, exist_ok=True)
    with ZipFile(jar) as source:
        for name in source.namelist():
            if name.startswith("spark/connect/") and name.endswith(".proto"):
                (out / Path(name).name).write_bytes(source.read(name))


if __name__ == "__main__":
    main()
