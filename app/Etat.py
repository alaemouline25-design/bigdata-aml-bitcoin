"""J5 : page « état de la chaîne ».  streamlit run app/Etat.py"""
import sqlite3
import subprocess
import sys
from pathlib import Path

import streamlit as st
from confluent_kafka.admin import AdminClient

RACINE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RACINE))
from streaming.base import ouvrir_base  # noqa: E402


def etat_kafka():
    client = AdminClient({"bootstrap.servers": "localhost:9092", "log_level": 0})
    return "transactions" in client.list_topics(timeout=5).topics, "topic « transactions »"


def etat_mongo():
    return True, f"{ouvrir_base().alertes.count_documents({})} alertes"


def etat_spark():
    actif = subprocess.run(["pgrep", "-f", "streaming.alertes"], capture_output=True).returncode == 0
    lot = ouvrir_base().lots.find_one(sort=[("ecrit_le", -1)])
    return actif, f"dernier lot : {lot['ecrit_le']:%d/%m %H:%M} UTC" if lot else "aucun lot"


st.set_page_config(page_title="État de la chaîne", page_icon="🔗", layout="wide")
titre, bouton = st.columns([5, 1])
titre.title("🔗 État de la chaîne")
titre.caption("Surveillance anti-blanchiment Bitcoin · mempool.space → Kafka → Spark → MongoDB")
bouton.button("🔄 Actualiser", width="stretch")

# --- Services ---
services = [("📨 Kafka", etat_kafka), ("🍃 MongoDB", etat_mongo), ("⚡ Requête Spark", etat_spark)]
actifs = 0
for colonne, (nom, controle) in zip(st.columns(3), services):
    try:
        ok, detail = controle()
    except Exception as e:  # un service éteint ne doit pas casser la page
        ok, detail = False, f"injoignable ({type(e).__name__})"
    actifs += ok
    with colonne.container(border=True):
        st.subheader(nom)
        st.markdown("### :green[● Actif]" if ok else "### :red[● Arrêté]")
        st.caption(detail)
st.progress(actifs / len(services), text=f"{actifs} service(s) actif(s) sur {len(services)}")

# --- DAG Airflow ---
st.header("🗓️ Dernier passage des DAG")
ETATS = {"success": "✅ Réussi", "failed": "❌ Échec", "running": "⏳ En cours", "queued": "🕒 En attente"}
base_airflow = Path.home() / "airflow-home" / "airflow.db"
try:
    with sqlite3.connect(f"file:{base_airflow}?mode=ro", uri=True) as con:
        lignes = con.execute(
            "SELECT dag_id, state, MAX(start_date) FROM dag_run GROUP BY dag_id ORDER BY dag_id"
        ).fetchall()
    st.dataframe(
        [{"DAG": d, "État": ETATS.get(e, e), "Début (UTC)": (t or "")[:16]} for d, e, t in lignes],
        hide_index=True, width="stretch")
    st.caption("test_blocage doit échouer : il vérifie que le contrôle qualité bloque une donnée altérée.")
except sqlite3.Error as e:
    st.error(f"Base d'Airflow illisible : {e}")

# --- Tables Delta ---
st.header("🗄️ Tables Delta")
tables = sorted(p.parent.name for p in (RACINE / "data" / "delta").rglob("_delta_log"))
couches = [("🥉 Bronze", "bronze"), ("🥈 Silver", "silver"), ("🥇 Gold", "gold")]
for colonne, (titre_couche, prefixe) in zip(st.columns(3), couches):
    noms = [t for t in tables if t.startswith(prefixe)]
    with colonne.container(border=True):
        st.metric(titre_couche, f"{len(noms)} table(s)")
        for t in noms:
            st.markdown(f"- `{t}`")
        if not noms:
            st.error("Aucune table")