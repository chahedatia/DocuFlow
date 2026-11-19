"""Générateur de charge asynchrone haute performance (Client Asyncio).

Illustre la programmation asynchrone (async/await, Event Loop) pour l'I/O réseau :
Injecte des centaines de documents en simultané sur le serveur TCP DocuFlow
au moyen d'un seul thread système grâce au multiplexage kqueue/epoll.
"""

import argparse
import asyncio
import json
import random
import struct
import time
from typing import Dict, List, Optional

# Modèles de documents fictifs utilisés pour générer la charge.
# Chaque tuple = (modèle de nom de fichier, modèle de contenu, type, nombre de pages).
# Les champs {i}, {amount}, {tva}, {ttc} sont remplacés à la génération.
DOCUMENT_TEMPLATES = [
    (
        "facture_fournisseur_{i}.txt",
        "FACTURE N° {i} - Société Alpha SARL\nMontant Total HT : {amount} EUR\n"
        "TVA 20% : {tva} EUR\nTotal TTC : {ttc} EUR\nConditions de règlement : 30 jours net.\n"
        "Prestation de conseil et maintenance logicielle pour architecture concurrente.",
        "facture",
        2,
    ),
    (
        "contrat_partenariat_{i}.txt",
        "ACCORD CADRE DE PARTENARIAT N° {i}\nEntre l'Entreprise DocuFlow et le Prestataire.\n"
        "Article 1 : Objet de la convention et obligations réciproques.\n"
        "Article 2 : Confidentialité et protection des données sensibles.\n"
        "Article 3 : Durée, résiliation et compétence juridictionnelle.",
        "contrat",
        4,
    ),
    (
        "rapport_audit_{i}.txt",
        "RAPPORT D'AUDIT TECHNIQUE QUALITÉ ET PERFORMANCE {i}\n"
        "Synthèse exécutive : analyse de la scalabilité et du comportement sous forte charge.\n"
        "Mesure du verrouillage, prévention des interblocages et résilience des processus.\n"
        "Conclusion : conformité totale aux exigences d'architecture GED temps réel.",
        "rapport",
        3,
    ),
]


async def send_single_document(
    host: str,
    port: int,
    doc_payload: Dict,
    semaphore: asyncio.Semaphore,
) -> Optional[Dict]:
    """Envoie un document unique via une coroutine asynchrone avec contrôle de concurrence."""
    # Le sémaphore limite le nombre de connexions ouvertes en même temps
    async with semaphore:
        try:
            # Ouverture de la connexion TCP (sans bloquer les autres coroutines)
            reader, writer = await asyncio.open_connection(host, port)

            # Sérialisation et encadrement avec préfixe de taille 4 octets
            # ("!I" = entier non signé de 4 octets, ordre réseau) pour que le
            # serveur sache combien d'octets lire
            body_bytes = json.dumps(doc_payload).encode("utf-8")
            header = struct.pack("!I", len(body_bytes))
            writer.write(header + body_bytes)
            await writer.drain()  # attend que les données soient bien envoyées

            # Lecture de l'acquittement (même format : 4 octets de taille + JSON)
            ack_header = await reader.readexactly(4)
            ack_len = struct.unpack("!I", ack_header)[0]
            ack_body = await reader.readexactly(ack_len)
            ack_data = json.loads(ack_body.decode("utf-8"))

            # Fermeture propre de la connexion
            writer.close()
            await writer.wait_closed()
            return ack_data

        except Exception as exc:
            # Toute erreur (connexion refusée, timeout...) est renvoyée sans planter le lot
            return {"status": "ERROR", "error": str(exc)}


async def run_async_batch_ingestion(
    host: str = "127.0.0.1",
    port: int = 9099,
    count: int = 100,
    max_concurrency: int = 50,
    inject_crash: bool = False,
) -> Dict:
    """Orchestre l'envoi concurrent d'un lot massif de documents via asyncio.gather()."""
    # Limite le nombre de sockets simultanées à max_concurrency
    semaphore = asyncio.Semaphore(max_concurrency)
    tasks: List[asyncio.Task] = []
    start_time = time.perf_counter()

    for i in range(1, count + 1):
        # Choix aléatoire d'un modèle de document et d'un montant fictif
        tmpl_name, tmpl_content, doc_type, pages = random.choice(DOCUMENT_TEMPLATES)
        amount = random.randint(100, 5000)
        content = tmpl_content.format(
            i=i,
            amount=amount,
            tva=round(amount * 0.2, 2),   # TVA à 20 %
            ttc=round(amount * 1.2, 2),   # Total toutes taxes comprises
        )

        # Démonstration : le 10ème document force un crash si demandé
        should_crash = inject_crash and (i == 10)

        # Message envoyé au serveur TCP pour ce document
        payload = {
            "id": f"async-{i:04d}",
            "filename": tmpl_name.format(i=i),
            "content": content,
            "doc_type": doc_type,
            "pages": pages,
            "should_crash": should_crash,
        }

        # Planifie l'envoi comme tâche asynchrone (démarre dès que possible)
        tasks.append(
            asyncio.create_task(
                send_single_document(host, port, payload, semaphore)
            )
        )

    # Exécution concurrente sans blocage de thread
    # (return_exceptions=True : une tâche en erreur n'interrompt pas les autres)
    results = await asyncio.gather(*tasks, return_exceptions=True)
    total_elapsed = time.perf_counter() - start_time

    # Bilan : un succès = acquittement "ACCEPTED" du serveur
    success_count = sum(1 for r in results if isinstance(r, dict) and r.get("status") == "ACCEPTED")
    error_count = len(results) - success_count
    # Débit en documents par seconde (évite la division par zéro)
    rate = count / total_elapsed if total_elapsed > 0 else 0.0

    return {
        "total_sent": count,
        "success_count": success_count,
        "error_count": error_count,
        "elapsed_seconds": round(total_elapsed, 3),
        "docs_per_second": round(rate, 1),
    }


def main() -> None:
    """Point d'entrée CLI pour injecter de la charge."""
    # Options de la ligne de commande
    parser = argparse.ArgumentParser(description="Client Asyncio d'injection documentaire DocuFlow")
    parser.add_argument("--host", default="127.0.0.1", help="Hôte TCP DocuFlow")
    parser.add_argument("--port", type=int, default=9099, help="Port TCP DocuFlow")
    parser.add_argument("--count", type=int, default=100, help="Nombre de documents à injecter")
    parser.add_argument("--concurrency", type=int, default=50, help="Nombre max de sockets concurrentes")
    parser.add_argument("--crash", action="store_true", help="Injecter un document empoisonné provoquant un crash")

    args = parser.parse_args()

    print(f"\n🚀 Lancement de l'injection asynchrone ({args.count} documents via {args.concurrency} flux)...")
    # asyncio.run démarre la boucle d'événements et exécute le lot jusqu'à la fin
    stats = asyncio.run(
        run_async_batch_ingestion(
            host=args.host,
            port=args.port,
            count=args.count,
            max_concurrency=args.concurrency,
            inject_crash=args.crash,
        )
    )

    # Affichage du bilan
    print("\n📊 Résultats de l'injection Asynchrone :")
    print(f"  • Documents soumis    : {stats['total_sent']}")
    print(f"  • Succès reçus        : {stats['success_count']}")
    print(f"  • Erreurs             : {stats['error_count']}")
    print(f"  • Temps total         : {stats['elapsed_seconds']} s")
    print(f"  • Débit réseau atteint: {stats['docs_per_second']} docs/seconde\n")


# Exécuté uniquement si le fichier est lancé directement (pas importé)
if __name__ == "__main__":
    main()