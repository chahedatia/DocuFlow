#!/usr/bin/env python3
"""Script de démonstration interactif pour tester les 3 canaux d'ingestion DocuFlow.

Envoie successivement :
1. Un ticket de caisse léger via Socket UDP (Port 9098)
2. Une facture lourde via Socket TCP avec acquittement (Port 9099)
3. Un contrat déposé dans le dossier surveillé (FolderWatcher)

Usage:
    python3 test_channels.py
"""

import json
from pathlib import Path
import socket
import struct
import time

HOST = "127.0.0.1"
TCP_PORT = 9099
UDP_PORT = 9098
DATA_DIR = Path(__file__).parent / "data" / "incoming"


def test_udp_channel():
    print("\n[1/3] ⚡ Envoi d'un datagramme rapide via UDP (Port 9098)...")
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    payload = {
        "filename": "ticket_borne_0842.txt",
        "client_name": "Borne Parking",
        "doc_type": "ticket",
        "content": "Transaction horodatée N° 0842. Parking Gare Centrale. Montant 4.80 EUR. Sans signature.",
    }
    data = json.dumps(payload).encode("utf-8")
    sock.sendto(data, (HOST, UDP_PORT))
    sock.close()
    print("  ✅ Datagramme UDP envoyé sans connexion (Fire-and-forget) !")
    print("  👉 Regardez votre navigateur : la carte apparaît avec le badge ORANGE [UDP] !")


def test_tcp_channel():
    print("\n[2/3] 🔌 Envoi d'une facture officielle via Socket TCP (Port 9099)...")
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.connect((HOST, TCP_PORT))
        payload = {
            "filename": "facture_peugeot_revision.pdf",
            "client_name": "Peugeot",
            "doc_type": "facture",
            "amount_str": "349,00 €",
            "pages": 2,
            "content": "Facture certifiée Peugeot N° 78912. Forfait révision vidange filtres freins. Total TTC 349.00 EUR.",
        }
        body = json.dumps(payload).encode("utf-8")
        header = struct.pack("!I", len(body))
        sock.sendall(header + body)

        # Réception de l'accusé de réception (ACK)
        ack_header = sock.recv(4)
        if ack_header:
            ack_len = struct.unpack("!I", ack_header)[0]
            ack_bytes = sock.recv(ack_len)
            ack_json = json.loads(ack_bytes.decode("utf-8"))
            print(f"  ✅ Facture TCP transmise ! Accusé de réception (ACK) : {ack_json.get('status')}")
            print("  👉 Regardez votre navigateur : la carte apparaît avec le badge VIOLET [TCP] et 349,00 € !")
        sock.close()
    except ConnectionRefusedError:
        print("  ❌ Connexion refusée. Vérifiez que DocuFlow est bien lancé dans un autre terminal (python3 run.py)")


def test_folder_channel():
    print("\n[3/3] 📂 Dépôt d'un fichier dans le dossier surveillé (FolderWatcher)...")
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    file_path = DATA_DIR / "contrat_renault_flotte.txt"
    file_path.write_text(
        "Accord-cadre de maintenance pour flotte automobile Renault Trucks. Numérisation certifiée scanner de bureau.",
        encoding="utf-8"
    )
    print(f"  ✅ Fichier écrit sur disque dans {file_path.name} !")
    print("  👉 Le thread FolderWatcher l'intercepte, l'ingère avec le badge BLEU [Dossier] et l'archive dans data/processed/ !")


def main():
    print("=" * 70)
    print("  🧪 TEST DES 3 CANAUX D'INGESTION CONCURRENTE (TCP, UDP, DOSSIER)")
    print("=" * 70)
    print("Assurez-vous que l'application est bien démarrée (python3 run.py) !")
    time.sleep(1)

    test_udp_channel()
    time.sleep(1.5)
    test_tcp_channel()
    time.sleep(1.5)
    test_folder_channel()

    print("\n" + "=" * 70)
    print("🎉 Test terminé ! Les 3 documents ont été traités en parallèle par les workers !")
    print("=" * 70)


if __name__ == "__main__":
    main()
