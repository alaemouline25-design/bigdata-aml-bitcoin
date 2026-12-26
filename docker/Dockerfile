FROM mcr.microsoft.com/devcontainers/python:1-3.11-bookworm
# Le depot apt de Yarn, present dans l'image de base, a une cle GPG invalide
# et fait echouer apt-get update : on le retire (Yarn ne sert pas ici)
RUN grep -rl "dl.yarnpkg.com" /etc/apt/sources.list.d | xargs -r rm -f
# Java est indispensable a Spark ; procps fournit la commande ps utilisee par Spark ;
# git-lfs evite l'echec du hook de push de Git
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps git-lfs \
 && rm -rf /var/lib/apt/lists/*
# delta-spark installe la version de PySpark compatible ; pandas est limite a la version 2
# car PySpark ne supporte pas encore pandas 3 ; pyarrow accelere le transfert Spark -> pandas
RUN python -m pip install --no-cache-dir delta-spark "pandas<3" pyarrow scikit-learn requests websockets
# torch en version CPU seulement (beaucoup plus legere que la version GPU)
RUN python -m pip install --no-cache-dir torch --index-url https://download.pytorch.org/whl/cpu
RUN python -m pip install --no-cache-dir confluent-kafka jsonschema pymongo python-dotenv streamlit pytest
