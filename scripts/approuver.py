"""Approbation humaine (niveau 2). Usage : python - <etiquette> [refuser]"""
import json, os, sys
D = "/opt/airflow/warehouse/approbations"
os.makedirs(D, exist_ok=True)
etiquette = sys.argv[1]
ok = not (len(sys.argv) > 2 and sys.argv[2] == "refuser")
json.dump({"approuve": ok}, open(f"{D}/{etiquette}.json", "w"))
print("approuve" if ok else "refuse", etiquette)