"""Approbation humaine (niveau 2). Usage : python - <etiquette> [refuser]"""
import glob, json, os, sys
D = "/opt/airflow/warehouse/approbations"
os.makedirs(D, exist_ok=True)
etiquette = sys.argv[1]
ok = not (len(sys.argv) > 2 and sys.argv[2] == "refuser")
en_attente = sorted(os.path.basename(p)[:-len(".attente")] for p in glob.glob(f"{D}/*.attente"))
if etiquette not in en_attente:
    print("etiquette inconnue :", etiquette)
    print("demandes en attente :", en_attente or "aucune")
    sys.exit(1)
json.dump({"approuve": ok}, open(f"{D}/{etiquette}.json", "w"))
print("approuve" if ok else "refuse", etiquette)