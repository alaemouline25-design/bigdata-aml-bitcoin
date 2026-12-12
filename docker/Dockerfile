FROM mcr.microsoft.com/devcontainers/python:1-3.11-bookworm
# Le depot apt de Yarn, present dans l'image de base, a une cle GPG invalide
# et fait echouer apt-get update : on le retire (Yarn ne sert pas ici)
RUN grep -rl "dl.yarnpkg.com" /etc/apt/sources.list.d | xargs -r rm -f
# Java est indispensable a Spark ; procps fournit la commande ps utilisee par Spark
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
# delta-spark installe la version de PySpark qui lui est compatible
RUN python -m pip install --no-cache-dir delta-spark pandas requests websockets
