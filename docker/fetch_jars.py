"""Télécharge les jars nécessaires à Spark 3.5.3 (Delta, Kafka, PostgreSQL) dans le dossier jars de PySpark.

Exécuté une seule fois au build des images Docker. Versions alignées sur pyspark==3.5.3 / delta-spark==3.2.0.
"""
import os
import urllib.request

import pyspark

MAVEN = "https://repo1.maven.org/maven2"
JARS = [
    "io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar",
    "io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar",
    "org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar",
    "org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar",
    "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar",
    "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar",
    "org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar",
]

dest = os.path.join(os.path.dirname(pyspark.__file__), "jars")
for rel in JARS:
    name = rel.rsplit("/", 1)[-1]
    target = os.path.join(dest, name)
    print(f"-> {name}")
    urllib.request.urlretrieve(f"{MAVEN}/{rel}", target)
    if os.path.getsize(target) < 10_000:
        raise SystemExit(f"Téléchargement suspect pour {name}")
print("OK :", dest)
