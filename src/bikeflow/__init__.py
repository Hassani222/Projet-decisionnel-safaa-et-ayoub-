"""BikeFlow : bibliothèque partagée par la couche speed, les jobs batch et le DAG Airflow."""
import os

# Les conteneurs Spark tournent en root, Airflow en uid 50000 / groupe 0, et tous écrivent dans les mêmes dossiers
# (lac Delta, governance/catalog_out, data/). Fichiers créés modifiables par le groupe : sinon "Permission denied".
os.umask(0o002)
