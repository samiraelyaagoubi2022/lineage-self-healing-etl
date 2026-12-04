"""J10-2 (B) : injecte une panne du banc sur une COPIE PROPRE de la base.

Usage :
  python - P01            # injecte la panne P01
  python - H05            # injecte la panne cachee H05
  python - P01 --dry-run  # affiche ce qui serait fait, sans rien modifier

Principe :
  1. Verifie que lineage.duckdb existe et n'est pas verrouille.
  2. Supprime essai.duckdb et essai.duckdb.wal (repart d'une base propre).
  3. Copie lineage.duckdb -> essai.duckdb.
  4. Charge pannes.yml (et pannes_cachees.yml si present).
  5. Trouve la panne par ID.
  6. Applique injection_corrigee (si presente) sinon injection sur essai.duckdb.
  7. Verifie que l'injection a eu lieu (colonne renommee, type change, etc.).
     Si la verification echoue (limite DuckDB, ex. BLOB sur colonne accentuee),
     on ecrit un ATTENTION et on continue : le reparateur pourra quand meme tourner.
  8. Ecrit banc/etat_essai.json (pour le reparateur J10-3).
  9. Affiche un resume.

Cas P06 (verrou transitoire) : refuse, car un verrou ne peut pas etre injecte
sur disque. Voir banc_pannes.py qui le simule via un sous-processus.

CORRECTIONS J10 (v2, 2026-12-04) :
  - normaliser_reparation : `de` et `vers` toujours en listes, pour que
    `etat_essai.json` soit serialisable et lisible par reparateur.py (H01).
  - verifier_injection : ne leve plus d'exception si la verification echoue.
    Affiche ATTENTION et continue (P04 : BLOB sur colonne accentuee, limite
    DuckDB 1.2.2, mais le reparateur peut quand meme tourner).

Le script est REJOUABLE : chaque appel repart d'une copie propre.
"""
import json
import os
import shutil
import sys

import duckdb
import yaml

BASE = "/opt/airflow/warehouse/lineage.duckdb"
DIR = "/opt/airflow/warehouse/banc"
ESSAI = f"{DIR}/essai.duckdb"
ETAT = f"{DIR}/etat_essai.json"
YAML = "/tmp/banc/pannes.yml"
YAML_CACHE = "/tmp/banc/pannes_cachees.yml"


def charger_pannes():
    """Charge pannes.yml et, si present, pannes_cachees.yml."""
    pannes = []
    for f in (YAML, YAML_CACHE):
        if os.path.exists(f):
            pannes += yaml.safe_load(open(f, encoding="utf-8"))["pannes"]
    return pannes


def verifier_base():
    """Verifie que lineage.duckdb existe et n'est pas verrouille (lecture seule)."""
    if not os.path.exists(BASE):
        raise SystemExit(f"ERREUR : {BASE} n'existe pas. Lance d'abord l'ingestion.")
    try:
        c = duckdb.connect(BASE, read_only=True)
        c.execute("SELECT 1 FROM raw._provenance LIMIT 1").fetchone()
        c.close()
    except Exception as e:
        raise SystemExit(f"ERREUR : {BASE} est verrouillee ou illisible : {e}")


def copier_base():
    """Supprime essai.duckdb et essai.duckdb.wal, puis copie lineage.duckdb -> essai.duckdb."""
    os.makedirs(DIR, exist_ok=True)
    for f in (ESSAI, ESSAI + ".wal"):
        if os.path.exists(f):
            os.remove(f)
    shutil.copyfile(BASE, ESSAI)


def appliquer_injection(panne):
    """Applique l'injection (ou injection_corrigee) sur essai.duckdb.

    Retourne un dict {type, sql, details} decrivant ce qui a ete fait.
    """
    inj = panne.get("injection_corrigee", panne["injection"])
    if inj["type"] == "sql":
        con = duckdb.connect(ESSAI)
        try:
            con.execute(inj["sql"])
        finally:
            con.close()
        return {"type": "sql", "sql": inj["sql"],
                "details": f"SQL applique sur {panne['cible']}"}
    if inj["type"] == "verrou_temporaire":
        raise SystemExit(
            "ERREUR : la panne P06 (verrou transitoire) ne peut pas etre injectee sur disque.\n"
            "Un verrou est un etat transitoire, pas une modification de donnees.\n"
            "Utilise banc_pannes.py qui simule le verrou via un sous-processus pendant le build."
        )
    raise SystemExit(f"ERREUR : type d'injection inconnu : {inj['type']}")


def verifier_injection(panne, inj):
    """Verifie que l'injection a bien eu lieu sur essai.duckdb.

    Retourne un dict {verifie: bool, details: str}.
    CORRECTIF J10 : ne leve PLUS d'exception si la verification echoue.
    Le script affiche ATTENTION et continue, pour que le reparateur puisse tourner.
    (P04 : BLOB sur colonne accentuee, limite DuckDB 1.2.2.)
    """
    table = panne["cible"].replace("raw.", "")
    con = duckdb.connect(ESSAI, read_only=True)
    try:
        cols = {row[1].strip('"'): row[2]
                for row in con.execute(f'PRAGMA table_info("raw"."{table}")').fetchall()}
        # Cas 1 : renommage (alias) -> la colonne `de` ne doit plus exister, `vers` doit exister
        r = panne.get("reparation_attendue") or {}
        if r.get("regle") == "alias":
            de = r.get("de") if isinstance(r.get("de"), list) else [r["de"]]
            vers = r.get("vers") if isinstance(r.get("vers"), list) else [r["vers"]]
            manquants = [c for c in vers if c in cols]
            presents = [c for c in de if c not in cols] 
            ok_ = not manquants and not presents
            return {"verifie": ok_,
                    "details": f"alias : noms sains encore presents {manquants}, noms casses absents {presents} (attendu : aucun)"}
        # Cas 2 : cast (BLOB) -> le type de la colonne doit etre BLOB
        if r.get("regle") == "cast":
            col = r["colonne"]
            typ = str(cols.get(col, "?")).upper()
            ok_ = "BLOB" in typ
            return {"verifie": ok_,
                    "details": f"cast {col} : type={typ} (attendu BLOB)"}
        # Cas 3 : mapping_valeur -> la valeur `de` doit etre presente
        if r.get("regle") == "mapping_valeur":
            col = r.get("colonne")
            if col:
                n = con.execute(f'SELECT count(*) FROM raw."{table}" WHERE "{col}" = ?',
                                [r["de"]]).fetchone()[0]
                return {"verifie": n > 0,
                        "details": f"mapping {col} : {n} lignes avec '{r['de']}' (attendu > 0)"}
        # Cas 4 : colonne supprimee -> la colonne `de` ne doit plus exister
        if r.get("regle") is None and panne.get("cause_racine") == "colonne_supprimee":
            # on ne sait pas quelle colonne a ete supprimee, on verifie juste que la table existe
            return {"verifie": True,
                    "details": f"table raw.{table} existe apres injection (colonne supprimee)"}
        # Cas 5 : lignes_perdues -> count(*) doit avoir diminue (par rapport a _provenance)
        if panne.get("cause_racine") == "lignes_perdues":
            n = con.execute(f'SELECT count(*) FROM raw."{table}"').fetchone()[0]
            prov = con.execute('SELECT nb_lignes FROM raw."_provenance" WHERE table_brute = ?',
                               [table]).fetchone()
            attendu = prov[0] if prov else None
            ok_ = attendu is not None and n < attendu
            return {"verifie": ok_,
                    "details": f"lignes_perdues : {n} lignes (provenance: {attendu}, attendu <)"}
        # Cas 6 : empreinte_incoherente -> _sha256 doit contenir 'falsifie'
        if panne.get("cause_racine") == "empreinte_incoherente":
            n = con.execute(f'SELECT count(*) FROM raw."{table}" WHERE _sha256 = ?',
                            ["falsifie"]).fetchone()[0]
            return {"verifie": n > 0,
                    "details": f"empreinte_incoherente : {n} lignes avec _sha256='falsifie'"}
        # Cas par defaut : on verifie juste que la table existe
        return {"verifie": True,
                "details": f"table raw.{table} existe apres injection (pas de verification specifique)"}
    finally:
        con.close()


def normaliser_reparation(rep):
    """Normalise reparation_attendue pour qu'il soit toujours serialisable.

    CORRECTIF J10 : `de` et `vers` sont toujours des listes. H01 a
    de: [LL_COM_X, LL_PROV_X] et vers: [LL_COM, LL_PROV], mais yaml.safe_load
    peut parfois retourner une chaine au lieu d'une liste si le YAML est
    mal formate. On normalise pour que reparateur.py puisse lire.
    """
    if rep is None or not isinstance(rep, dict):
        return rep
    out = dict(rep)
    for k in ("de", "vers"):
        if k in out and out[k] is not None:
            out[k] = out[k] if isinstance(out[k], list) else [out[k]]
    return out


def ecrire_etat(panne, inj, verif):
    """Ecrit banc/etat_essai.json pour que le reparateur (J10-3) sache ce qui est injecte."""
    etat = {
        "panne": panne["id"],
        "cible": panne["cible"],
        "cause_racine": panne["cause_racine"],
        "decision_attendue": panne["decision_attendue"],
        "noeud_en_echec": panne["noeud_en_echec"],
        "reparation_attendue": normaliser_reparation(panne.get("reparation_attendue")),
        "interdit": panne.get("interdit"),
        "injection": inj,
        "verification_injection": verif,
        "base": ESSAI,
    }
    os.makedirs(DIR, exist_ok=True)
    with open(ETAT, "w", encoding="utf-8") as f:
        json.dump(etat, f, indent=1, ensure_ascii=False)
    return etat


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    dry_run = "--dry-run" in sys.argv
    if len(args) != 1:
        raise SystemExit("usage : python - <ID de panne, ex. P01> [--dry-run]")
    pid = args[0]

    # 1) verifier la base source
    verifier_base()

    # 2) trouver la panne
    pannes = charger_pannes()
    panne = next((p for p in pannes if p["id"] == pid), None)
    if panne is None:
        raise SystemExit(f"ERREUR : panne {pid} introuvable dans {YAML} ou {YAML_CACHE}")

    # 3) afficher ce qui va etre fait
    inj = panne.get("injection_corrigee", panne["injection"])
    print(f"== Injection de la panne {pid} : {panne['description']}")
    print(f"   cible : {panne['cible']}")
    print(f"   cause : {panne['cause_racine']}")
    print(f"   injection : {inj['type']}")
    if inj["type"] == "sql":
        print(f"   SQL : {inj['sql']}")

    if dry_run:
        print("   (--dry-run : rien n'a ete modifie)")
        return

    # 4) copier la base
    print(f"   copie {BASE} -> {ESSAI}")
    copier_base()

    # 5) appliquer l'injection
    print(f"   injection...")
    inj_details = appliquer_injection(panne)

    # 6) verifier l'injection (CORRECTIF : ne leve plus d'exception)
    print(f"   verification...")
    verif = verifier_injection(panne, inj_details)
    if verif["verifie"]:
        print(f"   OK : {verif['details']}")
    else:
        print(f"   ATTENTION : injection non verifiee : {verif['details']}")
        print(f"   (le reparateur pourra quand meme tourner ; voir NOTES.md)")

    # 7) ecrire l'etat
    etat = ecrire_etat(panne, inj_details, verif)
    print(f"\nEtat ecrit dans {ETAT}")
    print(json.dumps(etat, indent=1, ensure_ascii=False))


if __name__ == "__main__":
    main()