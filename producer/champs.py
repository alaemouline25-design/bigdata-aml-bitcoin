"""Transforme le détail d'une transaction mempool.space en message `live` du contrat."""
from datetime import datetime, timezone


def heure_utc():
    # event_time : heure d'émission par le producteur, en UTC, format ISO 8601 terminé par Z
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def construire_message(tx):
    vin, vout = tx["vin"], tx["vout"]
    is_coinbase = any(v["is_coinbase"] for v in vin)

    # Champs obligatoires du contrat
    message = {
        "version": 1,
        "txid": tx["txid"],
        "source": "live",
        "event_time": heure_utc(),
        "fee": tx["fee"],
        "size": tx["size"],
        "weight": tx["weight"],
        "n_inputs": len(vin),
        "n_outputs": len(vout),
        "is_coinbase": is_coinbase,
        # Champs facultatifs : on compte les adresses distinctes, on ne les stocke JAMAIS
        "total_out_value": sum(o["value"] for o in vout),
        "n_out_addresses": len({o.get("scriptpubkey_address") for o in vout} - {None}),
    }
    # Pour une coinbase, le contrat dit que ces champs sont absents.
    # (Non vérifié : la forme exacte de `vin` d'une coinbase, à tester plus tard.)
    if not is_coinbase:
        message["total_in_value"] = sum(v["prevout"]["value"] for v in vin)
        message["parents"] = sorted({v["txid"] for v in vin})  # liste triée, sans doublon
        message["n_in_addresses"] = len(
            {v["prevout"].get("scriptpubkey_address") for v in vin} - {None}
        )
    return message