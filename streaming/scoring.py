"""Scores des transactions. Rejeu : forêt aléatoire. Direct : règle simple, NON validée."""

# Seuils de la règle du direct, fixés à la main (aucune étiquette en direct pour les régler)
MIN_ENTREES = 10
MIN_SORTIES = 10
MIN_VOLUME = 1_000_000_000      # satoshis, soit 10 BTC
MIN_TAUX_FRAIS = 50             # satoshis par vB (taille virtuelle = weight / 4)
SEUIL_DIRECT = 0.5              # au moins 2 motifs sur 4


def scorer_rejeu(df, paquet):
    """df contient les 165 attributs ; paquet vient de ml/sauver_modele.py."""
    df = df.copy()
    df["score"] = paquet["modele"].predict_proba(df[paquet["colonnes"]].to_numpy())[:, 1]
    df["seuil"] = paquet["seuil"]
    df["methode"] = "foret_aleatoire"
    df["motifs"] = [[] for _ in range(len(df))]
    return df


def motifs_direct(tx):
    if tx["is_coinbase"]:
        return []
    motifs = []
    if tx["n_inputs"] >= MIN_ENTREES:
        motifs.append("beaucoup_entrees")
    if tx["n_outputs"] >= MIN_SORTIES:
        motifs.append("beaucoup_sorties")
    if tx["total_out_value"] >= MIN_VOLUME:      # faux si la valeur est absente (NaN)
        motifs.append("gros_volume")
    if tx["weight"] > 0 and tx["fee"] / (tx["weight"] / 4) >= MIN_TAUX_FRAIS:
        motifs.append("frais_eleves")
    return motifs


def scorer_direct(df):
    df = df.copy()
    df["motifs"] = [motifs_direct(tx) for tx in df.to_dict("records")]
    df["score"] = [len(m) / 4 for m in df["motifs"]]
    df["seuil"] = SEUIL_DIRECT
    df["methode"] = "regle_non_validee"
    return df
