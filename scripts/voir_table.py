import duckdb
c = duckdb.connect('/opt/airflow/warehouse/banc/essai.duckdb', read_only=True)
print(c.execute('PRAGMA table_info("raw"."education_college_public_2023")').fetchall())