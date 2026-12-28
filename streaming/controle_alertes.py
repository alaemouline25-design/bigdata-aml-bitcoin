"""J5 : contrôle les alertes écrites dans MongoDB. Code 1 en cas d'échec."""
from streaming.base import ouvrir_base

OBLIGATOIRES = {"_id", "source", "score", "seuil", "methode", "motifs",
                "event_time", "ecrit_le", "latence_s"}
AUTORISES = OBLIGATOIRES | {"time_step"}   # tout autre champ = fuite possible
METHODES = {"replay": "foret_aleatoire", "live": "regle_non_validee"}

alertes = list(ouvrir_base().alertes.find())
erreurs = {
    "champ_manquant": sum(not OBLIGATOIRES <= a.keys() for a in alertes),
    "champ_interdit": sum(not a.keys() <= AUTORISES for a in alertes),
    "methode_incorrecte": sum(METHODES.get(a.get("source")) != a.get("methode") for a in alertes),
    "score_sous_seuil": sum(a.get("score", 0) < a.get("seuil", 1) for a in alertes),
    "doublons": len(alertes) - len({a["_id"] for a in alertes}),
}
print(f"Alertes lues : {len(alertes)}")
for nom, n in erreurs.items():
    print(f"  {nom:20} {n}")
ok = len(alertes) > 0 and not any(erreurs.values())
print("RESULTAT :", "OK" if ok else "ECHEC")
raise SystemExit(0 if ok else 1)
