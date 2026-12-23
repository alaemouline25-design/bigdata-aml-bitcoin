"""Construit un message 'live' (contrat version 1) à partir du détail d'une transaction
renvoyé par mempool.space (/api/tx/<txid>).

Seuls des comptages et des totaux sortent de ce module : jamais une adresse (loi 09-08)."""
import re
from datetime import datetime, timezone

HEX64 = re.compile(r"^[0-9a-f]{64}$")


def _heure_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _adresses_distinctes(elements):
    """Nombre d'adresses distinctes ; certaines sorties (OP_RETURN...) n'en ont pas."""
    return len({e["scriptpubkey_address"] for e in elements if e.get("scriptpubkey_address")})


def construire_message(tx, heure=None):
    """Lève KeyError, TypeError ou ValueError si le détail est inutilisable."""
    entrees = tx.get("vin") or []
    sorties = tx.get("vout") or []
    coinbase = any(bool(e.get("is_coinbase")) for e in entrees)

    message = {
        "version": 1,
        "txid": tx["txid"],
        "source": "live",
        "event_time": heure or _heure_utc(),
        "fee": int(tx["fee"]),
        "size": int(tx["size"]),
        "weight": int(tx["weight"]),
        "n_inputs": len(entrees),
        "n_outputs": len(sorties),
        "is_coinbase": coinbase,
        "total_out_value": sum(int(s.get("value", 0)) for s in sorties),
        "n_out_addresses": _adresses_distinctes(sorties),
    }
    if not coinbase:
        precedentes = [e.get("prevout") for e in entrees]
        if precedentes and all(isinstance(p, dict) and "value" in p for p in precedentes):
            message["total_in_value"] = sum(int(p["value"]) for p in precedentes)
            message["n_in_addresses"] = _adresses_distinctes(precedentes)
        parents = []
        for e in entrees:
            ident = e.get("txid", "")
            if HEX64.match(ident) and ident not in parents:
                parents.append(ident)
        message["parents"] = parents
    return message
