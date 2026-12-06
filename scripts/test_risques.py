"""Test de coherence politique / journal.
  Get-Content scripts\\test_risques.py | docker compose exec -T airflow python -
"""
import json, sys
sys.path.insert(0, "/opt/airflow/dags")
from lineage_utils.politique import charger, niveau, interdit_de_reparer

JOURNAL = "/opt/airflow/warehouse/banc/reparations.jsonl"
pol = charger()
ok = ko = ignores = 0
for l in open(JOURNAL, encoding="utf-8"):
    if not l.strip():
        continue
    e = json.loads(l)
    if e.get("cause") is None:
        ignores += 1
        continue
    erreurs = []
    regle = pol["causes"].get(e["cause"], pol["defaut"])
    if "max_valeurs_nouvelles" in regle and "nb_valeurs" not in e:
        erreurs.append("champ nb_valeurs absent (rejouer la panne)")
    else:
        attendu = niveau(e["cause"], e.get("nb_valeurs"), pol)
        if attendu != e.get("niveau"):
            erreurs.append(f"niveau politique {attendu} != journal {e.get('niveau')}")
        if e["decision"] == "reparer" and attendu == 3:
            erreurs.append("reparation appliquee sur une cause de niveau 3")
    if interdit_de_reparer(e["cause"], pol) and e["decision"] != "ne_pas_reparer":
        erreurs.append(f"cause interdite de reparation, decision {e['decision']}")
    if e["decision"] == "reparer" and e.get("niveau") == 2 and not e.get("verifie"):
        erreurs.append("niveau 2 applique sans verification")
    # Regles propres au LLM : il ne peut jamais etre au-dessous du niveau 2
    if e.get("source") == "llm" or e["cause"] == "proposition_llm":
        if e.get("niveau") != 2:
            erreurs.append(f"proposition LLM au niveau {e.get('niveau')} (attendu 2)")
        if e["decision"] not in ("approbation", "escalader"):
            erreurs.append(f"proposition LLM avec decision {e['decision']} (attendu approbation)")
        if e.get("applique"):
            erreurs.append("proposition LLM marquee appliquee")
    if erreurs:
        ko += 1
        print(f"ECART {e['panne']} ({e['cause']}) : " + " ; ".join(erreurs))
    else:
        ok += 1
connues = {"colonne_renommee", "type_modifie", "verrou_transitoire", "valeurs_derivees",
           "colonne_supprimee", "lignes_perdues", "donnee_perdue", "ecart_inconnu",
           "empreinte_incoherente", "table_absente", "proposition_llm"}
manquantes = connues - set(pol["causes"])
if manquantes:
    ko += 1
    print("CAUSES SANS POLITIQUE (defaut niveau 3) :", sorted(manquantes))
print(f"\n{ok} coherentes, {ko} ecarts, {ignores} ignorees")
sys.exit(1 if ko else 0)