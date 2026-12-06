"""Verification deterministe d'une proposition LLM et construction du SQL. Le LLM ne fournit jamais de SQL."""
import json
import re

IDENT = re.compile(r"^[A-Za-z0-9_]+$")


def extraire_json(texte):
    """Premier tableau JSON trouve dans la reponse, sinon None."""
    m = re.search(r"\[.*\]", texte or "", re.S)
    if not m:
        return None
    try:
        return json.loads(m.group(0))
    except Exception:
        return None


def construire_sql(table, props, ref, cur):
    """ref, cur : {table: {colonne: type}}. Renvoie (sqls, raison_du_rejet)."""
    if not IDENT.match(table or "") or table not in ref or table not in cur:
        return [], "table inconnue"
    manquantes = [c for c in ref[table] if c not in cur[table]]
    nouvelles = [c for c in cur[table] if c not in ref[table]]
    if not isinstance(props, list) or len(props) != len(manquantes) or not manquantes:
        return [], "la proposition ne couvre pas exactement les colonnes manquantes"
    de_vus, vers_vus, sqls = set(), set(), []
    for p in props:
        if not isinstance(p, dict) or set(p) != {"de", "vers"}:
            return [], "format invalide"
        de, vers = p["de"], p["vers"]
        if not (isinstance(de, str) and isinstance(vers, str)):
            return [], "format invalide"
        if not (IDENT.match(de) and IDENT.match(vers)) or de.startswith("_") or vers.startswith("_"):
            return [], "identifiant interdit"
        if de not in nouvelles or vers not in manquantes:
            return [], f"{de} -> {vers} : colonne inexistante ou mal orientee"
        if cur[table][de] != ref[table][vers]:
            return [], f"{de} -> {vers} : types differents"
        if de in de_vus or vers in vers_vus:
            return [], "appariement en double"
        de_vus.add(de)
        vers_vus.add(vers)
        sqls.append(f'ALTER TABLE raw."{table}" RENAME COLUMN "{de}" TO "{vers}"')
    return sqls, ""