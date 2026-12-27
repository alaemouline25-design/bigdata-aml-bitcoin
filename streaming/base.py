"""Connexion à MongoDB. L'adresse vient de MONGODB_URI (fichier .env), sinon MongoDB local."""
import os

from dotenv import load_dotenv
from pymongo import MongoClient


def ouvrir_base():
    load_dotenv()
    uri = os.environ.get("MONGODB_URI") or "mongodb://localhost:27017"
    client = MongoClient(uri, serverSelectionTimeoutMS=5000)
    client.admin.command("ping")
    return client[os.environ.get("MONGODB_BASE") or "aml"]
