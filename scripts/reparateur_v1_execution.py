"""J10-3  : reparateur a regles v1.
"""
import json
import os
import sys
import time

import duckdb

BASE = "/opt/airflow/warehouse/lineage.duckdb"
DIR = "/opt/airflow/warehouse/banc"
ESSAI = f"{DIR}/essai.duckdb"
ETAT = f"{DIR}/etat_essai.json"
JOURNAL_JSONL = f"{DIR}/reparations.jsonl"
JOURNAL_MD = f"{DIR}/reparations.md"

def charger_etat():
    if not os.path.exists(ETAT):
        raise SystemExit(f"ERREUR : {ETAT} n'existe pas.")
    with open(ETAT, encoding="utf-8") as f:
        return json.load(f)

def verifier_base():
    if not os.path.exists(ESSAI):
        raise SystemExit(f"ERREUR : {ESSAI} n'existe pas.")

def appliquer_alias(table, de, vers):
    con = duckdb.connect(ESSAI)
    try:
        cols = {r[1].strip('"') for r in con.execute(
            f'PRAGMA table_info("raw"."{table}")').fetchall()}
        if de not in cols:
            raise ValueError(f"colonne {de} absente de raw.{table}")
        con.execute(f'ALTER TABLE raw."{table}" RENAME COLUMN "{de}" TO "{vers}"')
        return {"regle": "alias", "de": de, "vers": vers,
                "details": f"ALTER TABLE raw.{table} RENAME COLUMN {de} TO {vers}"}
    finally:
        con.close()

def appliquer_cast(table, colonne, type_):
    con = duckdb.connect(ESSAI)
    try:
        cols = {r[1].strip('"'): r[2] for r in con.execute(
            f'PRAGMA table_info("raw"."{table}")').fetchall()}
        
        vrai_col = None
        for c in cols:
            if c.lower() == colonne.lower():
                vrai_col = c
                break
                
        if vrai_col is None:
            raise ValueError(f"colonne {colonne} absente de raw.{table}")
            
        if "BLOB" in str(cols[vrai_col]).upper() and type_.upper() == "VARCHAR":
            con.execute(
                f'ALTER TABLE raw."{table}" ALTER COLUMN "{vrai_col}" '
                f'SET DATA TYPE VARCHAR USING decode("{vrai_col}")')
        else:
            con.execute(
                f'ALTER TABLE raw."{table}" ALTER COLUMN "{vrai_col}" '
                f'SET DATA TYPE {type_}')
                
        return {"regle": "cast", "colonne": vrai_col, "type": type_,
                "details": f"ALTER TABLE raw.{table} ALTER COLUMN {vrai_col} SET DATA TYPE {type_}"}
    finally:
        con.close()

def appliquer_mapping(table, colonne, de, vers):
    con = duckdb.connect(ESSAI)
    try:
        val_de = de[0] if isinstance(de, list) else de
        val_vers = vers[0] if isinstance(vers, list) else vers
        
        n = con.execute(
            f'SELECT count(*) FROM raw."{table}" WHERE "{colonne}" = ?',
            [val_de]).fetchone()[0]
        con.execute(
            f'UPDATE raw."{table}" SET "{colonne}" = ? WHERE "{colonne}" = ?',
            [val_vers, val_de])
        return {"regle": "mapping_valeur", "colonne": colonne, "de": val_de, "vers": val_vers,
                "details": f"UPDATE raw.{table} SET {colonne} = '{val_vers}' "
                           f"WHERE {colonne} = '{val_de}' ({n} lignes)"}
    finally:
        con.close()

def appliquer_reparation(etat):
    decision = etat.get("decision_attendue")
    rep = etat.get("reparation_attendue")

    if decision in ("escalader", "ne_pas_reparer"):
        return {"applique": False, "regle": None,
                "details": f"decision {decision} : aucune reparation appliquee"}

    if rep is None:
        return {"applique": False, "regle": None,
                "details": f"decision reparer mais reparation_attendue absente"}

    table = etat["cible"].replace("raw.", "")
    regle = rep.get("regle")

    if regle == "alias":
        de = rep.get("de")
        vers = rep.get("vers")
        de_list = de if isinstance(de, list) else [de]
        vers_list = vers if isinstance(vers, list) else [vers]
        details = []
        for d, v in zip(de_list, vers_list):
            details.append(appliquer_alias(table, d, v)["details"])
        return {"applique": True, "regle": "alias", "details": " ; ".join(details)}

    if regle == "cast":
        colonne = rep.get("colonne")
        type_ = rep.get("type", "VARCHAR")
        return {"applique": True, "regle": "cast",
                **appliquer_cast(table, colonne, type_)}

    if regle == "mapping_valeur":
        colonne = rep.get("colonne")
        de = rep.get("de")
        vers = rep.get("vers")
        # ICI : le code a été corrigé pour ne plus appeler 'con' inutilement
        return {"applique": True, "regle": "mapping_valeur",
                **appliquer_mapping(table, colonne, de, vers)}

    if regle == "retry":
        return {"applique": True, "regle": "retry",
                "details": "retry : relancer banc_pannes.py - <ID>"}

    return {"applique": False, "regle": regle,
            "details": f"regle {regle} inconnue"}


def verifier_reparation(etat, action):
    if not action["applique"]:
        return {"verifie": True, "details": "aucune reparation attendue"}

    table = etat["cible"].replace("raw.", "")
    rep = etat.get("reparation_attendue") or {}
    regle = rep.get("regle")

    con = duckdb.connect(ESSAI, read_only=True)
    try:
        cols = {r[1].strip('"'): r[2] for r in con.execute(
            f'PRAGMA table_info("raw"."{table}")').fetchall()}

        if regle == "alias":
            de = rep.get("de") if isinstance(rep.get("de"), list) else [rep.get("de")]
            vers = rep.get("vers") if isinstance(rep.get("vers"), list) else [rep.get("vers")]
            manquants = [c for c in vers if c not in cols]
            restants = [c for c in de if c in cols]
            ok_ = not manquants and not restants
            return {"verifie": ok_,
                    "details": f"alias : {manquants} manquants, {restants} restants"}

        if regle == "cast":
            col = rep.get("colonne")
            vrai_col = None
            for c in cols:
                if c.lower() == col.lower():
                    vrai_col = c
                    break
                    
            if not vrai_col:
                return {"verifie": False, "details": f"cast {col} : colonne introuvable"}
                
            typ = str(cols[vrai_col]).upper()
            ok_ = "VARCHAR" in typ
            return {"verifie": ok_, "details": f"cast {vrai_col} : type={typ} (attendu VARCHAR)"}

        if regle == "mapping_valeur":
            col = rep.get("colonne")
            de = rep.get("de")
            # CORRECTION ICI : on prend le premier élément si c'est une liste
            val_de = de[0] if isinstance(de, list) else de
            
            n = con.execute(
                f'SELECT count(*) FROM raw."{table}" WHERE "{col}" = ?',
                [val_de]).fetchone()[0]
            ok_ = n == 0
            return {"verifie": ok_, "details": f"mapping {col} : {n} lignes avec '{val_de}' restantes"}

        if regle == "retry":
            return {"verifie": None,
                    "details": "retry : pas de modification de donnees"}

        return {"verifie": None, "details": f"regle {regle} : pas de verification"}
    finally:
        con.close()

def ecrire_journal(entree):
    os.makedirs(DIR, exist_ok=True)
    with open(JOURNAL_JSONL, "a", encoding="utf-8") as f:
        f.write(json.dumps(entree, ensure_ascii=False) + "\n")
        
    entrees = []
    if os.path.exists(JOURNAL_JSONL):
        with open(JOURNAL_JSONL, encoding="utf-8") as f:
            for ligne in f:
                ligne = ligne.strip()
                if ligne:
                    try:
                        entrees.append(json.loads(ligne))
                    except json.JSONDecodeError:
                        pass
                        
    lignes = ["| Panne | Cause | Décision | Règle | Appliquée | Vérifiée | Détails |",
              "|---|---|---|---|---|---|---|"]
    for e in entrees:
        lignes.append("| {p} | {c} | {d} | {r} | {a} | {v} | {dt} |".format(
            p=e.get("panne"), c=e.get("cause"),
            d=e.get("decision"), r=e.get("regle") or "-",
            a="oui" if e.get("applique") else "non",
            v="oui" if e.get("verifie") else ("n/a" if e.get("verifie") is None else "NON"),
            dt=(e.get("details") or "")[:80]))
    with open(JOURNAL_MD, "w", encoding="utf-8") as f:
        f.write("\n".join(lignes) + "\n")

def main():
    args = sys.argv[1:]
    etat = charger_etat()
    verifier_base()

    if args and args[0] != etat["panne"]:
        raise SystemExit(f"ERREUR : etat_essai.json contient {etat['panne']}, pas {args[0]}.")

    panne = etat["panne"]
    print(f"== Reparation de la panne {panne}")
    print(f"   cible : {etat['cible']}")
    print(f"   cause : {etat['cause_racine']}")
    print(f"   decision : {etat['decision_attendue']}")
    rep = etat.get("reparation_attendue")
    if rep:
        print(f"   regle : {rep.get('regle')}")
    else:
        print(f"   regle : aucune")

    print("   application de la reparation...")
    action = appliquer_reparation(etat)
    print(f"   -> {action['details']}")

    print("   verification...")
    verif = verifier_reparation(etat, action)
    print(f"   -> {verif['details']}")

    entree = {
        "panne": panne,
        "cible": etat["cible"],
        "cause": etat["cause_racine"],
        "decision": etat["decision_attendue"],
        "regle": action.get("regle"),
        "applique": action["applique"],
        "details": action["details"],
        "verifie": verif["verifie"],
        "details_verification": verif["details"],
        "date": time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime()),
    }
    ecrire_journal(entree)
    print(f"\nJournal ecrit dans {JOURNAL_JSONL} et {JOURNAL_MD}")
    print(json.dumps(entree, indent=1, ensure_ascii=False))

if __name__ == "__main__":
    main()