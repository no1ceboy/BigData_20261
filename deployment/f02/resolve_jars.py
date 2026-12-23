"""Resolve aligned Maven artifacts at image build, not during an offline run."""
import json
from pathlib import Path
import shutil
from pyspark.sql import SparkSession

PACKAGES = [
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7",
    "io.graphframes:graphframes-spark3_2.12:0.12.3",
]
spark = (SparkSession.builder.master("local[1]").appName("f02-image-resolution")
         .config("spark.jars.packages", ",".join(PACKAGES))
         .config("spark.jars.repositories", "https://repo.maven.apache.org/maven2")
         .config("spark.ui.enabled", "false").getOrCreate())
scala = spark._jvm.scala.util.Properties.versionNumberString()
assert spark.version == "3.5.7", spark.version
assert scala.startswith("2.12."), scala
spark.stop()
out = Path("/opt/freewaypulse/jars")
out.mkdir(parents=True, exist_ok=True)
for jar in (Path.home() / ".ivy2/jars").glob("*.jar"):
    shutil.copy2(jar, out / jar.name)
assert list(out.glob("*kafka*")) and list(out.glob("*graphframes*"))
out.parent.joinpath("maven.json").write_text(json.dumps({"packages": PACKAGES, "scala": scala}, indent=2))
