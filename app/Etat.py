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
    topics = AdminClient({"bootstrap.servers": "localhost:9092", "log_level": 0}).list_topics(timeout=5).topics
    return "transactions" in topics, "topic « transactions »"


def etat_mongo():
    n = ouvrir_base().alertes.count_documents({})
    return True, f"{n} alertes"


def etat_spark():
    actif = subprocess.run(["pgrep", "-f", "streaming.alertes"], capture_output=True).returncode == 0
    lot = ouvrir_base().lots.find_one(sort=[("ecrit_le", -1)])
    dernier = f"dernier lot : {lot['ecrit_le']:%d/%m %H:%M} UTC" if lot else "aucun lot"
    return actif, dernier


st.set_page_config(page_title="État de la chaîne")
st.title("État de la chaîne")
st.button("Actualiser")

for nom, controle in [("Kafka", etat_kafka), ("MongoDB", etat_mongo), ("Requête Spark", etat_spark)]:
    try:
        ok, detail = controle()
    except Exception as e:  # un service éteint ne doit pas casser la page
        ok, detail = False, f"injoignable ({type(e).__name__})"
    (st.success if ok else st.error)(f"**{nom}** : {'actif' if ok else 'arrêté'} · {detail}")

st.subheader("Dernier passage de chaque DAG")
base_airflow = Path.home() / "airflow-home" / "airflow.db"
try:
    with sqlite3.connect(f"file:{base_airflow}?mode=ro", uri=True) as con:
        lignes = con.execute(
            "SELECT dag_id, state, MAX(start_date) FROM dag_run GROUP BY dag_id ORDER BY dag_id"
        ).fetchall()
    st.table([{"DAG": d, "État": e, "Début (UTC)": (t or "")[:16]} for d, e, t in lignes])
except sqlite3.Error as e:
    st.error(f"Base d'Airflow illisible : {e}")

st.subheader("Tables Delta présentes")
tables = sorted(str(p.parent.relative_to(RACINE)) for p in (RACINE / "data" / "delta").rglob("_delta_log"))
if tables:
    st.table([{"Table": t} for t in tables])
else:
    st.error("Aucune table Delta trouvée")