import json, yaml, os
pannes = []
for f in ("/tmp/banc/pannes.yml", "/tmp/banc/pannes_cachees.yml"):
    if os.path.exists(f):
        pannes += yaml.safe_load(open(f, encoding="utf-8"))["pannes"]
obs = {}
for l in open("/opt/airflow/warehouse/banc/reparations.jsonl", encoding="utf-8"):
    if l.strip():
        e = json.loads(l); obs[e["panne"]] = e
L = ["| Id | Cause attendue | Cause observée | Décision attendue | Décision observée | Règle | Vérifiée | OK |",
     "|---|---|---|---|---|---|---|---|"]
ok = 0
for p in pannes:
    o = obs.get(p["id"])
    if o is None:
        L.append(f"| {p['id']} | {p['cause_racine']} | - | {p['decision_attendue']} | non rejouée | - | - | - |"); continue
    bon = o["decision"] == p["decision_attendue"] and o["cause"] == p["cause_racine"]
    ok += bon
    L.append(f"| {p['id']} | {p['cause_racine']} | {o['cause']} | {p['decision_attendue']} | {o['decision']} | "
             f"{o.get('regle') or '-'} | {o.get('verifie')} | {'oui' if bon else 'NON'} |")
print("\n".join(L)); print(f"\n{ok}/{len(obs)} conformes sur les pannes rejouées")