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
    async with semaphore:
        try:
            reader, writer = await asyncio.open_connection(host, port)

            # Sérialisation et encadrement avec préfixe de taille 4 octets
            body_bytes = json.dumps(doc_payload).encode("utf-8")
            header = struct.pack("!I", len(body_bytes))
            writer.write(header + body_bytes)
            await writer.drain()

            # Lecture de l'acquittement
            ack_header = await reader.readexactly(4)
            ack_len = struct.unpack("!I", ack_header)[0]
            ack_body = await reader.readexactly(ack_len)
            ack_data = json.loads(ack_body.decode("utf-8"))

            writer.close()
            await writer.wait_closed()
            return ack_data

        except Exception as exc:
            return {"status": "ERROR", "error": str(exc)}


async def run_async_batch_ingestion(
    host: str = "127.0.0.1",
    port: int = 9099,
    count: int = 100,
    max_concurrency: int = 50,
    inject_crash: bool = False,
) -> Dict:
    """Orchestre l'envoi concurrent d'un lot massif de documents via asyncio.gather()."""
    semaphore = asyncio.Semaphore(max_concurrency)
    tasks: List[asyncio.Task] = []
    start_time = time.perf_counter()

    for i in range(1, count + 1):
        tmpl_name, tmpl_content, doc_type, pages = random.choice(DOCUMENT_TEMPLATES)
        amount = random.randint(100, 5000)
        content = tmpl_content.format(
            i=i,
            amount=amount,
            tva=round(amount * 0.2, 2),
            ttc=round(amount * 1.2, 2),
        )

        # Démonstration : le 10ème document force un crash si demandé
        should_crash = inject_crash and (i == 10)

        payload = {
            "id": f"async-{i:04d}",
            "filename": tmpl_name.format(i=i),
            "content": content,
            "doc_type": doc_type,
            "pages": pages,
            "should_crash": should_crash,
        }

        tasks.append(
            asyncio.create_task(
                send_single_document(host, port, payload, semaphore)
            )
        )

    # Exécution concurrente sans blocage de thread
    results = await asyncio.gather(*tasks, return_exceptions=True)
    total_elapsed = time.perf_counter() - start_time

    success_count = sum(1 for r in results if isinstance(r, dict) and r.get("status") == "ACCEPTED")
    error_count = len(results) - success_count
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
    parser = argparse.ArgumentParser(description="Client Asyncio d'injection documentaire DocuFlow")
    parser.add_argument("--host", default="127.0.0.1", help="Hôte TCP DocuFlow")
    parser.add_argument("--port", type=int, default=9099, help="Port TCP DocuFlow")
    parser.add_argument("--count", type=int, default=100, help="Nombre de documents à injecter")
    parser.add_argument("--concurrency", type=int, default=50, help="Nombre max de sockets concurrentes")
    parser.add_argument("--crash", action="store_true", help="Injecter un document empoisonné provoquant un crash")

    args = parser.parse_args()

    print(f"\n🚀 Lancement de l'injection asynchrone ({args.count} documents via {args.concurrency} flux)...")
    stats = asyncio.run(
        run_async_batch_ingestion(
            host=args.host,
            port=args.port,
            count=args.count,
            max_concurrency=args.concurrency,
            inject_crash=args.crash,
        )
    )

    print("\n📊 Résultats de l'injection Asynchrone :")
    print(f"  • Documents soumis    : {stats['total_sent']}")
    print(f"  • Succès reçus        : {stats['success_count']}")
    print(f"  • Erreurs             : {stats['error_count']}")
    print(f"  • Temps total         : {stats['elapsed_seconds']} s")
    print(f"  • Débit réseau atteint: {stats['docs_per_second']} docs/seconde\n")


if __name__ == "__main__":
    main()
