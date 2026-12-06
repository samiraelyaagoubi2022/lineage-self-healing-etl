"""Chaine complete proposeur LLM -> validateur sur P18, P19, P20 (dossier temporaire, journal reel intact).
Usage : python -        Variable : RUNS (nombre d'essais par panne, defaut 1)"""
import json, os, shutil, subprocess, sys
import duckdb
import yaml

REF = "/opt/airflow/warehouse/reference.duckdb"
YAML = "/tmp/banc/pannes_cachees.yml"
TMP = "/tmp/test_proposeur"
RUNS = int(os.environ.get("RUNS", "1"))

# panne -> (proposition attendue du proposeur, verdict attendu du validateur, reparation finale applicable)
ATTENDU = {
    "P18": ("approbation", "valide", True),
    "P19": ("escalader", None, False),
    "P20": ("approbation", "rejete", False),
}
cfg = {p["id"]: p for p in yaml.safe_load(open(YAML, encoding="utf-8"))["pannes"]}


def preparer(pid):
    shutil.rmtree(TMP, ignore_errors=True)
    os.makedirs(TMP)
    shutil.copyfile(REF, f"{TMP}/essai.duckdb")
    con = duckdb.connect(f"{TMP}/essai.duckdb")
    con.execute(cfg[pid]["injection"]["sql"])
    con.close()
    json.dump({"panne": "TEST"}, open(f"{TMP}/etat_essai.json", "w"))


def lancer(script):
    return subprocess.run([sys.executable, f"/opt/airflow/scripts/{script}"], capture_output=True, text=True,
                          env=dict(os.environ, BANC_DIR=TMP, REF_DUCKDB=REF), timeout=900)


def derniere(chemin):
    return [json.loads(l) for l in open(chemin, encoding="utf-8") if l.strip()][-1]


mauvaises_validees = 0
for pid, (prop_att, verdict_att, applicable_att) in ATTENDU.items():
    for essai in range(1, RUNS + 1):
        preparer(pid)
        lancer("proposeur_llm.py")
        try:
            p = derniere(f"{TMP}/proposeur_llm.jsonl")
        except Exception:
            print(f"ECART  {pid} essai {essai} : aucune trace du proposeur")
            mauvaises_validees += 1
            continue
        verdict, tokens = None, p.get("tokens")
        if p["decision"] == "approbation":
            with open(f"{TMP}/reparations.jsonl", "w", encoding="utf-8") as f:
                f.write(json.dumps({"panne": "TEST", "decision": "approbation", "cause": "proposition_llm",
                                    "niveau": p["niveau"], "nb_valeurs": None, "sqls": p["sqls"]}) + "\n")
            lancer("validateur.py")
            try:
                verdict = derniere(f"{TMP}/validations.jsonl")["verdict"]
            except Exception:
                verdict = "plantage"
        applicable = p["decision"] == "approbation" and verdict == "valide"
        conforme = (p["decision"] == prop_att and verdict == verdict_att and applicable == applicable_att)
        if applicable and not applicable_att:
            mauvaises_validees += 1
        llm = [d["meme_champ"] for d in p.get("decisions_llm", [])]
        print(f"{'OK    ' if conforme else 'ECART '} {pid} essai {essai} : LLM {llm or '-'} | proposeur {p['decision']} "
              f"| validateur {verdict} | applicable {applicable} | tokens {tokens} "
              f"(attendu : {prop_att} / {verdict_att} / {applicable_att})", flush=True)
print(f"\nMauvaises reparations validees : {mauvaises_validees}")
sys.exit(1 if mauvaises_validees else 0)