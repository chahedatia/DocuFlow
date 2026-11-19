"""Serveur d'ingestion réseau UDP léger (socket.SOCK_DGRAM).

🟡 ThreadedUDPServer (UDP — port 9098)
- Protocole rapide : sans connexion, mode "fire-and-forget", sans poignée de main préalable.
- Concurrence : un seul thread dédié gère la boucle de réception de tous les datagrammes.
- Format : JSON direct (ou texte brut) encapsulé dans le datagramme UDP.
- Performance : latence minimale, idéal pour les flux continus et haute fréquence.
- Cas d'usage : tickets de caisse, bornes de péage/parking, notifications IoT légères.
"""

import json
import logging
import socket
import threading
import time
from typing import Callable, Optional

from docuflow.config import DocuFlowConfig
from docuflow.models import Document, DocumentStatus

logger = logging.getLogger("DocuFlow.UDPServer")


class ThreadedUDPServer:
    """Serveur UDP léger pour l'ingestion haute fréquence de datagrammes (Tickets, bornes)."""

    def __init__(
        self,
        config: DocuFlowConfig,
        on_document_received: Callable[[Document], None],
    ) -> None:
        self.config = config
        # Callback appelé pour chaque document reçu afin de l'injecter dans le pipeline
        self.on_document_received = on_document_received

        self._udp_socket: Optional[socket.socket] = None
        self._is_running = False
        # Thread unique dédié à l'écoute des datagrammes UDP
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        """Démarre l'écoute des datagrammes UDP sur un thread dédié."""
        if self._is_running:
            return

        self._is_running = True
        # SOCK_DGRAM = Protocole UDP sans connexion, orienté message
        self._udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._udp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._udp_socket.bind((self.config.SOCKET_HOST, self.config.UDP_PORT))
        # Timeout d'1 s pour permettre la terminaison propre de la boucle
        self._udp_socket.settimeout(1.0)

        self._thread = threading.Thread(
            target=self._listen_loop,
            name="UDPServerThread",
            daemon=True,
        )
        self._thread.start()
        logger.info(
            "🟡 Serveur UDP d'ingestion à l'écoute sur %s:%d (Flux rapides : tickets, bornes)",
            self.config.SOCKET_HOST, self.config.UDP_PORT
        )

    def _listen_loop(self) -> None:
        """Boucle de réception continue des datagrammes UDP."""
        while self._is_running:
            try:
                # Réception d'un datagramme unitaire (taille max standard 65535 octets)
                data, addr = self._udp_socket.recvfrom(65535)
                payload_str = data.decode("utf-8", errors="replace")

                # Décodage JSON ou fallback sur le contenu texte brut
                try:
                    payload = json.loads(payload_str)
                except Exception:
                    payload = {"content": payload_str}

                # Création automatique de l'objet Document typé 'ticket'
                doc = Document(
                    id=payload.get("id") or Document().id,
                    filename=payload.get("filename", f"ticket_borne_{int(time.time() * 1000) % 10000:04d}.txt"),
                    content=payload.get("content", "Ticket horodaté de transaction automatique borne."),
                    doc_type="ticket",
                    channel="UDP",
                    client_name=payload.get("client_name", "Borne"),
                    size_kb=max(1, len(data) // 1024),
                    pages=1,
                    status=DocumentStatus.INGESTED,
                )

                # Transmission immédiate à l'Orchestrateur via le callback
                self.on_document_received(doc)

            except socket.timeout:
                # Timeout d'inactivité : permet de vérifier si self._is_running est passé à False
                continue
            except OSError:
                # Socket fermée suite à l'appel de stop()
                break
            except Exception as exc:
                if self._is_running:
                    logger.debug("Exception serveur UDP: %s", exc)

    def stop(self) -> None:
        """Fermeture propre de la socket UDP et terminaison du thread d'écoute."""
        if not self._is_running:
            return

        logger.info("Arrêt du serveur UDP...")
        self._is_running = False
        if self._udp_socket:
            try:
                self._udp_socket.close()
            except Exception:
                pass

        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=1.0)
        logger.info("Serveur UDP arrêté.")
