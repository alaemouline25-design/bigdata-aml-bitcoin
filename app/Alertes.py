"""Page des alertes.   streamlit run app/Alertes.py"""
import sys
from pathlib import Path

import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from streaming.base import ouvrir_base

MAX_LIGNES = 1000
SOURCES = {"Rejeu (modèle)": "replay", "Direct (règle non validée)": "live"}

st.set_page_config(page_title="Alertes AML Bitcoin", layout="wide")
st.title("Alertes anti-blanchiment")


@st.cache_resource
def base():
    return ouvrir_base()


try:
    db = base()
except Exception as e:
    st.error(f"MongoDB injoignable : {type(e).__name__}")
    st.stop()

source = SOURCES[st.sidebar.radio("Source", list(SOURCES))]
score_min = st.sidebar.slider("Score minimal", 0.0, 1.0, 0.0, 0.05)
if source == "live":
    st.warning("Le direct n'a pas d'étiquettes : ces alertes viennent d'une règle simple, non validée.")


@st.fragment(run_every="5s")
def afficher():
    filtre = {"source": source, "score": {"$gte": score_min}}
    total = db.alertes.count_documents(filtre)
    df = pd.DataFrame(db.alertes.find(filtre).sort("ecrit_le", -1).limit(MAX_LIGNES))
    if df.empty:
        st.info("Aucune alerte pour ce choix.")
        return

    c1, c2, c3 = st.columns(3)
    c1.metric("Alertes", total)
    c2.metric("Latence médiane", f"{df['latence_s'].median():.1f} s")
    c3.metric("Dernière alerte (UTC)", f"{df['ecrit_le'].max():%d/%m %H:%M:%S}")

    df = df.rename(columns={"_id": "txid"})
    colonnes = ["txid", "score", "seuil", "ecrit_le", "latence_s"]
    colonnes.insert(1, "time_step" if source == "replay" else "motifs")
    st.dataframe(df[colonnes], hide_index=True, width="stretch")
    if total > MAX_LIGNES:
        st.caption(f"Les {MAX_LIGNES} alertes les plus récentes sont affichées ; la latence porte sur elles.")

    fenetres = pd.DataFrame(db.fenetres.find({"source": source}).sort("debut", -1).limit(60))
    if not fenetres.empty:
        st.subheader("Messages reçus par minute")
        st.bar_chart(fenetres, x="debut", y="messages")


afficher()
