import os

import requests


def notifier(texte):
    """Envoie un message au webhook si NOTIF_WEBHOOK existe, sinon l'ecrit dans le log. Ne leve jamais d'exception."""
    url = os.environ.get("NOTIF_WEBHOOK")
    if not url:
        print("NOTIF (pas de webhook) :", texte)
        return False
    try:
        # 'content' pour Discord, 'text' pour Slack
        r = requests.post(url, json={"content": texte[:1800], "text": texte[:1800]}, timeout=10)
        return r.status_code < 300
    except Exception as e:
        print("NOTIF impossible :", e)
        return False