import sys
sys.path.insert(0, "/opt/airflow/dags")
from lineage_utils.proposition import construire_sql, extraire_json

ref = {"t": {"NOM": "VARCHAR", "REGION": "VARCHAR", "_sha256": "VARCHAR"}}
cur = {"t": {"NOM": "VARCHAR", "ZONE_1": "VARCHAR", "COPIE_B": "VARCHAR", "_sha256": "VARCHAR"}}
mal = 0


def cas(nom, props, attendu_ok, table="t", cur_=cur):
    global mal
    sqls, raison = construire_sql(table, props, ref, cur_)
    ok = bool(sqls) == attendu_ok
    mal += not ok
    print("OK    " if ok else "ECART ", nom, "|", sqls or raison)


cas("bonne proposition", [{"de": "ZONE_1", "vers": "REGION"}], True)
cas("sens inverse", [{"de": "REGION", "vers": "ZONE_1"}], False)
cas("colonne inventee", [{"de": "XXX", "vers": "REGION"}], False)
cas("injection SQL", [{"de": 'ZONE_1" TO "x"; DROP TABLE raw.t; --', "vers": "REGION"}], False)
cas("colonne technique", [{"de": "ZONE_1", "vers": "_sha256"}], False)
cas("champ en trop", [{"de": "ZONE_1", "vers": "REGION", "sql": "DROP"}], False)
cas("proposition vide", [], False)
cas("pas une liste", {"de": "ZONE_1", "vers": "REGION"}, False)
cas("table inconnue", [{"de": "ZONE_1", "vers": "REGION"}], False, table="autre")
cur_types = {"t": {"NOM": "VARCHAR", "ZONE_1": "BLOB", "_sha256": "VARCHAR"}}
cas("types differents", [{"de": "ZONE_1", "vers": "REGION"}], False, cur_=cur_types)
cas("deux fois la meme", [{"de": "ZONE_1", "vers": "REGION"}, {"de": "ZONE_1", "vers": "REGION"}], False)

for txt, attendu in [('Voici : [{"de":"A","vers":"B"}] fin', True), ("rien", False), ("[pas du json]", False)]:
    ok = (extraire_json(txt) is not None) == attendu
    mal += not ok
    print("OK    " if ok else "ECART ", "extraire_json", repr(txt))
print("tout est conforme" if not mal else f"{mal} ecart(s)")
sys.exit(1 if mal else 0)