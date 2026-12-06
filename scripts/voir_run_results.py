"""Affiche les tests en echec dans run_results.json pour une panne donnee."""
import json
import sys

pid = sys.argv[1]
f = f"/tmp/banc_target_{pid}/run_results.json"
print(f"Fichier : {f}")
print(f"Existe : {__import__('os').path.exists(f)}")
if not __import__('os').path.exists(f):
    sys.exit(1)

data = json.load(open(f, encoding="utf-8"))
print(f"Nombre de resultats : {len(data.get('results', []))}")
print()
for r in data.get("results", []):
    if r["status"] in ("error", "fail"):
        nom = r["unique_id"].split(".")[2]
        sql = str(r.get("compiled_code") or r.get("compiled_sql") or "")
        print(f"== {nom}")
        print(f"   status : {r['status']}")
        print(f"   failures : {r.get('failures')}")
        print(f"   message : {str(r.get('message'))[:150]}")
        print(f"   compiled_code (300 premiers car.) :")
        print(f"   {sql[:300]}")
        print()