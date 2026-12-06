"""Liste les tables creees par dbt build --store-failures (schema dbt_test__audit)."""
import duckdb

c = duckdb.connect('/opt/airflow/warehouse/banc/essai.duckdb', read_only=True)
tables = c.execute(
    "SELECT table_name FROM information_schema.tables "
    "WHERE table_schema = 'dbt_test__audit'"
).fetchall()
print("Tables dbt_test__audit :", [r[0] for r in tables])

# Affiche aussi les colonnes de chaque table, pour verifier que `table_brute` existe
for (nom,) in tables:
    cols = [r[0] for r in c.execute(
        f'PRAGMA table_info("dbt_test__audit"."{nom}")').fetchall()]
    print(f"  {nom} -> {cols}")
c.close()