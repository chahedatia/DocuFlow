"""Surveillance d'un répertoire d'ingestion documentaire (Thread I/O-bound).

Scanne périodiquement un dossier local pour détecter l'arrivée de nouveaux fichiers
(numérisations, exports comptables, PDF/TXT), les intègre au pipeline et les déplace
vers le répertoire d'archivage ou d'échec.
"""

import logging
from pathlib import Path
import shutil
import threading
import time
from typing import Callable, Optional

from docuflow.config import DocuFlowConfig
from docuflow.models import Document, DocumentStatus

logger = logging.getLogger("DocuFlow.FolderWatcher")


class FolderWatcher:
    """Agent de surveillance de système de fichiers sur thread dédié."""

    def __init__(
        self,
        config: DocuFlowConfig,
        on_document_received: Callable[[Document], None],
    ) -> None:
        self.config = config
        # Fonction de rappel (callback) appelée pour chaque document détecté :
        # elle envoie le document vers le pipeline de traitement
        self.on_document_received = on_document_received
        # Signal d'arrêt : permet de stopper proprement la boucle du thread
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        """Démarre le thread de surveillance du dossier."""
        # Évite de lancer deux surveillances en même temps
        if self._thread and self._thread.is_alive():
            return

        # Crée les dossiers nécessaires (incoming, processed, failed) s'ils n'existent pas
        self.config.ensure_directories()
        self._stop_event.clear()

        # Thread "daemon" : il s'arrête automatiquement avec le programme principal
        self._thread = threading.Thread(
            target=self._watch_loop,
            name="FolderWatcherThread",
            daemon=True,
        )
        self._thread.start()
        logger.info("Surveillance du dossier activée sur : %s", self.config.INCOMING_DIR)

    def _watch_loop(self) -> None:
        """Boucle de détection et d'ingestion des fichiers."""
        while not self._stop_event.is_set():
            try:
                # Liste tous les fichiers présents dans le dossier d'arrivée
                incoming_files = list(self.config.INCOMING_DIR.glob("*"))
                for file_path in incoming_files:
                    if self._stop_event.is_set():
                        break

                    # Ignorer les fichiers temporaires ou cachés
                    if file_path.name.startswith(".") or file_path.suffix == ".tmp":
                        continue

                    if file_path.is_file():
                        self._process_file(file_path)

            except Exception as exc:
                # Une erreur de scan ne doit pas arrêter la surveillance
                logger.error("Erreur lors du scan du dossier d'ingestion: %s", exc)

            # Attente interrompable via Event.wait() :
            # pause entre deux scans, mais réveil immédiat si stop() est appelé
            self._stop_event.wait(self.config.WATCHER_POLL_INTERVAL)

    def _process_file(self, file_path: Path) -> None:
        """Lit le fichier, l'envoie au pipeline et déplace le fichier source."""
        try:
            # Vérification de stabilité (éviter de lire un fichier en cours d'écriture)
            # On compare la taille avant et après une courte pause
            size_initial = file_path.stat().st_size
            time.sleep(0.05)
            if not file_path.exists() or file_path.stat().st_size != size_initial:
                return  # Fichier en cours d'écriture, sera pris au prochain tour

            content = file_path.read_text(encoding="utf-8", errors="replace")

            # Détection de simulation de crash via le nom du fichier
            should_crash = "crash" in file_path.name.lower() or "poison" in file_path.name.lower()

            # Estimation simplifiée du nombre de pages (1 page tous les 1500 caractères)
            pages = max(1, len(content) // 1500 + 1)

            # Déplacement vers le dossier traité
            # (le fichier quitte "incoming", donc il ne sera pas ingéré deux fois)
            dest = self.config.PROCESSED_DIR / file_path.name
            shutil.move(str(file_path), str(dest))
            logger.info("Fichier ingéré depuis le dossier: %s", file_path.name)

            # Création de l'objet Document à partir du fichier lu
            doc = Document(
                filename=file_path.name,
                source_path=str(dest.resolve()),
                content=content,
                doc_type="scan_dossier",
                pages=pages,
                should_crash=should_crash,
                status=DocumentStatus.INGESTED,
            )

            # Envoi vers le pipeline
            self.on_document_received(doc)

        except Exception as exc:
            # En cas d'échec, le fichier est déplacé dans le dossier des échecs
            logger.error("Échec de traitement du fichier %s: %s", file_path.name, exc)
            try:
                shutil.move(str(file_path), str(self.config.FAILED_DIR / file_path.name))
            except Exception:
                # Si le déplacement échoue aussi, on ignore pour ne pas bloquer la boucle
                pass

    def stop(self) -> None:
        """Arrêt propre du thread de surveillance."""
        if not self._thread or not self._thread.is_alive():
            return

        logger.info("Arrêt de la surveillance de dossier...")
        # Déclenche le signal d'arrêt, puis attend la fin du thread (2 s maximum)
        self._stop_event.set()
        self._thread.join(timeout=2.0)
        logger.info("Surveillance de dossier arrêtée.")