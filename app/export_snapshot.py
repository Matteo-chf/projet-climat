"""Exporte un instantané des collections Atlas vers app/data/*.csv (repli du tableau de bord).

À lancer UNE fois (Colab ou poste local) avec MONGO_URI dans l'environnement :
    python app/export_snapshot.py
Le tableau de bord lit Atlas en priorité et utilise ces CSV si la connexion est impossible.
"""
import os
import pandas as pd
from pymongo import MongoClient

uri = os.environ["MONGO_URI"]  # jamais écrite dans le dépôt
db = MongoClient(uri, serverSelectionTimeoutMS=8000)["climat_europe"]
os.makedirs("app/data", exist_ok=True)
for coll in ["processed_climate_annual", "processed_climate_city", "ml_clusters"]:
    df = pd.DataFrame(list(db[coll].find({}, {"_id": 0})))
    for c in df.columns:
        if "processed_at" in c or c in ("source_collection", "pipeline"):
            df = df.drop(columns=c)
    df.to_csv(f"app/data/{coll}.csv", index=False)
    print(coll, len(df), "lignes")
