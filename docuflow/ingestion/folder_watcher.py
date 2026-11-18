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
        self.on_document_received = on_document_received
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        """Démarre le thread de surveillance du dossier."""
        if self._thread and self._thread.is_alive():
            return

        self.config.ensure_directories()
        self._stop_event.clear()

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
                logger.error("Erreur lors du scan du dossier d'ingestion: %s", exc)

            # Attente interrompable via Event.wait()
            self._stop_event.wait(self.config.WATCHER_POLL_INTERVAL)

    def _process_file(self, file_path: Path) -> None:
        """Lit le fichier, l'envoie au pipeline et déplace le fichier source."""
        try:
            # Vérification de stabilité (éviter de lire un fichier en cours d'écriture)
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
            dest = self.config.PROCESSED_DIR / file_path.name
            shutil.move(str(file_path), str(dest))
            logger.info("Fichier ingéré depuis le dossier: %s (id: %s)", file_path.name, doc_id if 'doc_id' in locals() else file_path.name)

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
            logger.error("Échec de traitement du fichier %s: %s", file_path.name, exc)
            try:
                shutil.move(str(file_path), str(self.config.FAILED_DIR / file_path.name))
            except Exception:
                pass

    def stop(self) -> None:
        """Arrêt propre du thread de surveillance."""
        if not self._thread or not self._thread.is_alive():
            return

        logger.info("Arrêt de la surveillance de dossier...")
        self._stop_event.set()
        self._thread.join(timeout=2.0)
        logger.info("Surveillance de dossier arrêtée.")
