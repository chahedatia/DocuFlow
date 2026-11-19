"""Bus d'événements asynchrone et diffusion temps réel (Pattern Pub/Sub + SSE).

Fait le pont entre les threads/processus de traitement et l'Event Loop Asyncio :
permet à n'importe quel thread d'émettre des événements via call_soon_threadsafe()
et diffuse les événements vers les clients Web en flux continu SSE (Server-Sent Events).
"""

import asyncio
from collections import deque
import json
import logging
import threading
import time
from typing import Any, Deque, Dict, List, Optional, Set

logger = logging.getLogger("DocuFlow.EventBus")


class AsyncEventBus:
    """Bus d'événements asynchrone assurant le pont entre threads et Event Loop."""

    def __init__(self, history_size: int = 50) -> None:
        self.history_size = history_size
        # Historique des derniers événements (taille max fixe : les plus anciens
        # sont supprimés automatiquement). Utile pour un client qui se connecte
        # en retard et veut rattraper ce qu'il a manqué.
        self._history: Deque[Dict[str, Any]] = deque(maxlen=history_size)
        # Files des abonnés (un client SSE = une asyncio.Queue)
        self._subscribers: Set[asyncio.Queue] = set()
        # Boucle d'événements asyncio principale (renseignée via set_loop)
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        # Verrou protégeant l'historique : il est modifié par plusieurs threads
        self._lock = threading.Lock()

    def set_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        """Enregistre la boucle d'événements asyncio principale."""
        self._loop = loop

    def publish_from_thread(self, event_type: str, data: Dict[str, Any]) -> None:
        """Méthode thread-safe appelée depuis n'importe quel thread ou callback."""
        # Construction de l'événement avec son type, ses données et l'heure d'émission
        event = {
            "type": event_type,
            "data": data,
            "timestamp": time.time(),
        }

        # Section critique : ajout à l'historique protégé par le verrou
        with self._lock:
            self._history.append(event)

        if self._loop and self._loop.is_running():
            # Injection sécurisée dans la boucle asyncio depuis un thread externe.
            # Les asyncio.Queue ne sont pas thread-safe : on ne doit pas les toucher
            # directement depuis un autre thread, d'où call_soon_threadsafe.
            self._loop.call_soon_threadsafe(self._dispatch_to_subscribers, event)

    def _dispatch_to_subscribers(self, event: Dict[str, Any]) -> None:
        """Diffusion de l'événement à toutes les files clientes SSE actives."""
        # Exécutée dans la boucle asyncio (donc sans verrou nécessaire)
        dead_subscribers = []
        for q in self._subscribers:
            try:
                # put_nowait : ne bloque jamais, lève QueueFull si la file est pleine
                q.put_nowait(event)
            except asyncio.QueueFull:
                # File saturée, le client est probablement trop lent ou déconnecté
                dead_subscribers.append(q)
            except Exception:
                dead_subscribers.append(q)

        # Retrait des abonnés défaillants après la boucle
        # (on ne modifie pas l'ensemble pendant qu'on le parcourt)
        for q in dead_subscribers:
            self._subscribers.discard(q)

    def subscribe(self) -> asyncio.Queue:
        """Abonne un nouveau flux SSE (retourne une asyncio.Queue dédiée)."""
        # Chaque client a sa propre file, limitée à 100 événements
        q: asyncio.Queue = asyncio.Queue(maxsize=100)
        self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        """Désabonne une file de flux SSE."""
        self._subscribers.discard(q)

    def get_history(self) -> List[Dict[str, Any]]:
        """Retourne la copie thread-safe des derniers événements survenus."""
        # On renvoie une copie (list) pour que l'appelant ne modifie pas l'original
        with self._lock:
            return list(self._history)