import yaml

CHEMIN = "/opt/airflow/dags/lineage_utils/risques.yml"


def charger():
    return yaml.safe_load(open(CHEMIN, encoding="utf-8"))


def niveau(cause, nb_valeurs=None, politique=None):
    """Niveau de risque d'une cause. Cause inconnue ou non mesurable : niveau 3."""
    pol = politique or charger()
    regle = pol["causes"].get(cause, pol["defaut"])
    maxi = regle.get("max_valeurs_nouvelles")
    if maxi is not None and (nb_valeurs is None or nb_valeurs > maxi):
        return 3
    return regle["niveau"]


def interdit_de_reparer(cause, politique=None):
    pol = politique or charger()
    return bool(pol["causes"].get(cause, {}).get("interdit_de_reparer"))