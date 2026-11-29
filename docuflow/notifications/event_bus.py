"""Historique d'événements thread-safe pour le Dashboard Web."""

from collections import deque
import logging
import threading
import time
from typing import Any, Dict, List

logger = logging.getLogger("DocuFlow.EventBus")


class AsyncEventBus:
    """Conserve l'historique des événements récents de façon thread-safe."""

    def __init__(self, history_size: int = 60) -> None:
        self.history_size = history_size
        # File circulaire à taille fixe : supprime automatiquement les plus anciens
        self._history = deque(maxlen=history_size)
        # Verrou protégeant l'accès concurrent entre threads
        self._lock = threading.Lock()

    def publish_from_thread(self, event_type: str, data: Dict[str, Any]) -> None:
        """Enregistre un événement émis par n'importe quel thread."""
        event = {
            "type": event_type,
            "data": data,
            "timestamp": time.time(),
        }
        with self._lock:
            self._history.append(event)

    def get_history(self) -> List[Dict[str, Any]]:
        """Retourne une copie thread-safe de l'historique des événements."""
        with self._lock:
            return list(self._history)