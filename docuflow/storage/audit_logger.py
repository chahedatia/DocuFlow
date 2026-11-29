"""Journalisation d'audit thread-safe avec verrou (threading.Lock).

Chaque événement est écrit immédiatement sur disque au format JSON Lines.
Le verrou garantit qu'un seul thread écrit à la fois, évitant toute corruption
du fichier en contexte multi-threadé.
"""

import json
import logging
import threading
from datetime import datetime
from pathlib import Path
from typing import Any, Dict

# Récupération d'un logger nommé pour tracer l'état de la journalisation
logger = logging.getLogger("DocuFlow.AuditLogger")


class AsyncAuditLogger:
  """Journalisation d'audit thread-safe : écrit chaque événement dans un fichier JSON Lines."""

  def __init__(self, log_file_path: Path) -> None:
    # Chemin complet du fichier de logs (ex: Path("logs/audit.jsonl"))
    self.log_file_path = log_file_path
    # Verrou (exclusion mutuelle) : un seul thread peut entrer dans la section critique à la fois
    self._verrou = threading.Lock()
    # Descripteur/flux du fichier ouvert (initialisé dans start() et fermé dans stop())
    self._file_handle = None

  def start(self) -> None:
    """Ouvre le fichier journal en mode append."""
    # Crée le dossier parent s'il n'existe pas encore (sans lever d'erreur s'il existe déjà)
    self.log_file_path.parent.mkdir(parents=True, exist_ok=True)
    # Ouvre le fichier en mode ajout ("a") en UTF-8 pour conserver les logs existants
    self._file_handle = open(self.log_file_path, "a", encoding="utf-8")
    logger.info("Journal d'audit ouvert : %s", self.log_file_path)

  def log_event(self, event_type: str, details: Dict[str, Any]) -> None:
    """Écrit un événement JSON sur une ligne du fichier (thread-safe)."""
    # Préparation de l'événement (peut être faite en parallèle par chaque thread avant le verrou)
    entry = {
        "timestamp": datetime.now().isoformat(),
        "event": event_type,
        "details": details,
    }
    # Sérialisation en une ligne JSON (format JSON Lines) avec retour à la ligne
    line = json.dumps(entry, ensure_ascii=False) + "\n"

    # --- Section critique : accès exclusif au fichier partagé ---
    with self._verrou:
      # Vérifie que le fichier est bien ouvert avant d'écrire
      if self._file_handle and not self._file_handle.closed:
        self._file_handle.write(line)
        # Force l'écriture immédiate du tampon vers le disque
        self._file_handle.flush()

  def stop(self) -> None:
    """Ferme proprement le fichier journal."""
    # Protège la fermeture pour qu'elle ne se fasse pas pendant qu'un thread écrit
    with self._verrou:
      if self._file_handle and not self._file_handle.closed:
        # Vide les dernières données en attente avant de fermer
        self._file_handle.flush()
        self._file_handle.close()
    logger.info("Journal d'audit fermé.")