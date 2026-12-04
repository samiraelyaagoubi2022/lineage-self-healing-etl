"""Affiche les tests relationships et leur attached_node dans le manifest."""
import json

m = json.load(open('/opt/airflow/dbt/target/manifest.json'))
print(f"Nombre de nodes : {len(m['nodes'])}")
print()
for k, v in m['nodes'].items():
    if v.get('resource_type') != 'test':
        continue
    nom = v.get('name', '')
    if 'relationships' not in nom:
        continue
    print(f"== {nom}")
    print(f"   attached_node : {v.get('attached_node')}")
    print(f"   test_metadata.kwargs.model : {(v.get('test_metadata') or {}).get('kwargs', {}).get('model')}")
    print(f"   depends_on.nodes : {v.get('depends_on', {}).get('nodes')}")
    print()