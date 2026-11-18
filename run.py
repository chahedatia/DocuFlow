#!/usr/bin/env python3
"""Point d'entrée principal pour exécuter la plateforme DocuFlow.

Lance l'ensemble des modules (Serveur Socket, Workers Multiprocessing,
Superviseur, Thread d'Audit, et Dashboard Web temps réel).

Usage:
    python3 run.py
    python3 run.py --workers 4 --port 8080 --socket-port 9099
"""

import argparse
import logging
import os
import signal
import sys
import time

# Ajouter le répertoire racine au PYTHONPATH
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from docuflow.config import DocuFlowConfig
from docuflow.orchestrator import DocuFlowOrchestrator

BANNER = r"""
  ____                   _____ _               
 |  _ \  ___   ___ _   _|  ___| | _____      __
 | | | |/ _ \ / __| | | | |_  | |/ _ \ \ /\ / /
 | |_| | (_) | (__| |_| |  _| | | (_) \ V  V / 
 |____/ \___/ \___|\__,_|_|   |_|\___/ \_/\_/  
 ==============================================
  Laboratoire Concurrent de GED & Pipeline IA  
  Multiprocessing • Multithreading • Asyncio • Sockets
 ==============================================
"""


def setup_logging(verbose: bool = False) -> None:
    """Configure la journalisation console avec format lisible."""
    log_level = logging.DEBUG if verbose else logging.INFO
    log_format = "%(asctime)s [%(levelname)s] [%(name)s] %(message)s"
    logging.basicConfig(level=log_level, format=log_format, datefmt="%H:%M:%S")


def main() -> None:
    """Initialise et lance l'orchestrateur DocuFlow."""
    parser = argparse.ArgumentParser(description="DocuFlow - Système Concurrent de Traitement Documentaire")
    parser.add_argument("--workers", type=int, default=None, help="Nombre de workers de calcul multiprocessing")
    parser.add_argument("--port", type=int, default=8080, help="Port d'écoute du tableau de bord Web (HTTP/SSE)")
    parser.add_argument("--socket-port", type=int, default=9099, help="Port d'écoute de l'ingestion TCP")
    parser.add_argument("--no-lock", action="store_true", help="Démarrer sans verrou d'index (mode démonstration)")
    parser.add_argument("-v", "--verbose", action="store_true", help="Activer les logs détaillés de debug")

    args = parser.parse_args()
    setup_logging(args.verbose)

    print(BANNER)

    # Initialisation de la configuration
    cfg = DocuFlowConfig()
    if args.workers:
        cfg.NUM_WORKERS = args.workers
    if args.port:
        cfg.DASHBOARD_PORT = args.port
    if args.socket_port:
        cfg.SOCKET_PORT = args.socket_port
    if args.no_lock:
        cfg.USE_INDEX_LOCK = False

    orchestrator = DocuFlowOrchestrator(cfg)

    # Gestion des signaux de terminaison propre
    def shutdown_handler(signum, frame):
        print("\n\nSignal d'interruption reçu. Arrêt propre en cours...")
        orchestrator.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown_handler)
    signal.signal(signal.SIGTERM, shutdown_handler)

    # Démarrage
    orchestrator.start()

    print("\n✅ DocuFlow est opérationnel et prêt pour l'évaluation !")
    print("------------------------------------------------------------------")
    print(f"  🌐 Tableau de bord Web : http://{cfg.DASHBOARD_HOST}:{cfg.DASHBOARD_PORT}")
    print(f"  🔌 Ingestion TCP Socket: {cfg.SOCKET_HOST}:{cfg.SOCKET_PORT} (Fiable : Factures, Contrats)")
    print(f"  ⚡ Ingestion UDP Socket: {cfg.SOCKET_HOST}:{cfg.UDP_PORT} (Rapide : Tickets, Datagrammes)")
    print(f"  📂 Dossier surveillé   : {cfg.INCOMING_DIR}")
    print(f"  ⚙️ Workers actifs      : {cfg.NUM_WORKERS} processus (Multiprocessing)")
    print(f"  🔒 Verrou d'index      : {'ACTIF (Sécurisé)' if cfg.USE_INDEX_LOCK else 'DÉSACTIVÉ (Race Condition Démo)'}")
    print("------------------------------------------------------------------")
    print("Commandes utiles depuis un autre terminal :")
    print("  • Injection Asyncio : python3 -m docuflow.ingestion.async_client --count 100")
    print("  • Benchmark GIL     : python3 benchmark_gil.py")
    print("  • Tests unitaires   : python3 -m unittest discover tests")
    print("------------------------------------------------------------------")
    print("Appuyez sur [Ctrl + C] pour quitter proprement à tout moment.\n")

    # Main thread d'attente
    try:
        while True:
            time.sleep(1.0)
    except (KeyboardInterrupt, SystemExit):
        pass
    finally:
        orchestrator.stop()


if __name__ == "__main__":
    main()
