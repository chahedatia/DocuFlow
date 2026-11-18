"""Configuration globale du système DocuFlow.

Centralise les paramètres réseau, de concurrence (processus, threads),
des répertoires de stockage et des options de démonstration pédagogique.
"""

from dataclasses import dataclass, field
import os
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent.parent


@dataclass
class DocuFlowConfig:
    """Paramètres d'exécution de l'application DocuFlow."""

    # Paramètres Réseau (Sockets TCP & UDP)
    SOCKET_HOST: str = "127.0.0.1"
    SOCKET_PORT: int = 9099          # TCP (Flux fiables : factures, contrats)
    UDP_PORT: int = 9098             # UDP (Flux rapides : tickets, bornes)
    SOCKET_BACKLOG: int = 64
    SOCKET_TIMEOUT: float = 10.0

    # Paramètres Dashboard Web (HTTP & SSE)
    DASHBOARD_HOST: str = "127.0.0.1"
    DASHBOARD_PORT: int = 8080

    # Paramètres Multiprocessing (Pipeline CPU-bound)
    NUM_WORKERS: int = max(2, min(os.cpu_count() or 4, 8))
    WORKER_HEARTBEAT_INTERVAL: float = 0.5  # Fréquence des battements de cœur (secondes)
    SUPERVISOR_CHECK_INTERVAL: float = 0.5  # Fréquence de vérification du superviseur
    WORKER_TIMEOUT_THRESHOLD: float = 3.0   # Détection de worker figé/planté

    # Paramètres Multithreading & Stockage
    USE_INDEX_LOCK: bool = True             # Verrou actif par défaut (désactivable pour démo)
    WATCHER_POLL_INTERVAL: float = 1.0      # Intervalle de scan du dossier d'ingestion

    # Répertoires de données
    DATA_DIR: Path = field(default_factory=lambda: BASE_DIR / "data")
    INCOMING_DIR: Path = field(default_factory=lambda: BASE_DIR / "data" / "incoming")
    PROCESSED_DIR: Path = field(default_factory=lambda: BASE_DIR / "data" / "processed")
    FAILED_DIR: Path = field(default_factory=lambda: BASE_DIR / "data" / "failed")
    LOGS_DIR: Path = field(default_factory=lambda: BASE_DIR / "data" / "logs")

    # Options d'intensité CPU (pour simulations de charge OCR / NLP)
    OCR_COMPLEXITY_ITERATIONS: int = 150_000  # Nombre d'itérations de calcul lourd par page

    def ensure_directories(self) -> None:
        """Crée automatiquement les dossiers requis s'ils n'existent pas."""
        for directory in [self.DATA_DIR, self.INCOMING_DIR, self.PROCESSED_DIR, self.FAILED_DIR, self.LOGS_DIR]:
            directory.mkdir(parents=True, exist_ok=True)


# Instance singleton par défaut
config = DocuFlowConfig()
