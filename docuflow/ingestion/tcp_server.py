"""Serveur d'ingestion réseau TCP multi-threadé (socket.SOCK_STREAM).

🔵 ThreadedSocketServer (TCP — port 9099)
- Protocole fiable : garantit la réception complète et ordonnée (orienté connexion).
- Concurrence : chaque client connecté est pris en charge par un thread dédié (1 client = 1 thread).
- Cadrage / Framing : trames délimitées par un préfixe de 4 octets (longueur réseau gros-boutien '!I')
  suivi du JSON encodé en UTF-8.
- Acquittement : renvoie un accusé de réception (ACK) binaire/JSON au client.
- Cas d'usage : documents critiques et volumineux (factures, contrats, bilans, PDF lourds).
"""

import json
import logging
import socket
import struct
import threading
from typing import Callable, Optional

from docuflow.config import DocuFlowConfig
from docuflow.models import Document, DocumentStatus

logger = logging.getLogger("DocuFlow.TCPServer")


class ThreadedSocketServer:
    """Serveur TCP concurrent avec gestion des connexions et threads de service dédiés."""

    def __init__(
        self,
        config: DocuFlowConfig,
        on_document_received: Callable[[Document], None],
    ) -> None:
        self.config = config
        # Callback appelé pour chaque document reçu afin de l'injecter dans le pipeline
        self.on_document_received = on_document_received

        self._server_socket: Optional[socket.socket] = None
        self._is_running = False

        # Thread d'acceptation des connexions entrantes
        self._listener_thread: Optional[threading.Thread] = None

        # Ensemble des sockets clientes actives, protégé par un Lock pour éviter les races
        self._active_connections_lock = threading.Lock()
        self._active_connections: set[socket.socket] = set()

    def start(self) -> None:
        """Initialise la socket TCP d'écoute et démarre le thread d'acceptation."""
        if self._is_running:
            return

        self._is_running = True
        # SOCK_STREAM = Protocole TCP fiable
        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # SO_REUSEADDR permet de réutiliser immédiatement l'adresse sans attendre le TIME_WAIT
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_socket.bind((self.config.SOCKET_HOST, self.config.SOCKET_PORT))
        self._server_socket.listen(self.config.SOCKET_BACKLOG)
        # Timeout de 1.0 s pour permettre l'interruption propre de la boucle d'acceptation
        self._server_socket.settimeout(1.0)

        self._listener_thread = threading.Thread(
            target=self._accept_loop,
            name="TCPServerListenerThread",
            daemon=True,
        )
        self._listener_thread.start()
        logger.info(
            "🔵 Serveur TCP d'ingestion à l'écoute sur %s:%d (Flux fiables : factures, contrats)",
            self.config.SOCKET_HOST, self.config.SOCKET_PORT
        )

    def _accept_loop(self) -> None:
        """Boucle acceptant les nouvelles connexions TCP entrantes."""
        while self._is_running:
            try:
                client_sock, client_addr = self._server_socket.accept()

                # Enregistrement thread-safe de la socket cliente active
                with self._active_connections_lock:
                    self._active_connections.add(client_sock)

                # 1 thread dédié par client : traitement concurrent des flux
                client_thread = threading.Thread(
                    target=self._handle_client,
                    args=(client_sock, client_addr),
                    name=f"ClientWorker-{client_addr[0]}:{client_addr[1]}",
                    daemon=True,
                )
                client_thread.start()

            except socket.timeout:
                # Timeout d'écoute : permet de revérifier self._is_running pour un arrêt propre
                continue
            except OSError:
                # Socket fermée suite à l'arrêt du serveur
                break
            except Exception as exc:
                if self._is_running:
                    logger.error("Erreur acceptation socket TCP: %s", exc)

    def _handle_client(self, sock: socket.socket, addr: tuple) -> None:
        """Traite les trames transmises par un client TCP connecté."""
        sock.settimeout(self.config.SOCKET_TIMEOUT)
        try:
            while self._is_running:
                # Étape 1 : lecture du préfixe de cadrage (4 octets = longueur totale du payload)
                header = self._recv_exact(sock, 4)
                if not header:
                    break  # Fermeture de la connexion par le client

                msg_len = struct.unpack("!I", header)[0]
                # Sécurité : protection contre les allocations de mémoire excessives (> 10 Mo)
                if msg_len > 10 * 1024 * 1024:
                    logger.warning("Trame rejetée (taille excessive: %d octets) de %s", msg_len, addr)
                    break

                # Étape 2 : lecture intégrale du corps du message
                payload_bytes = self._recv_exact(sock, msg_len)
                if not payload_bytes:
                    break

                payload_str = payload_bytes.decode("utf-8", errors="replace")
                data = json.loads(payload_str)

                # Étape 3 : instanciation du Document avec ses métadonnées
                document = Document(
                    id=data.get("id") or data.get("doc_id") or Document().id,
                    filename=data.get("filename", "flux_socket.txt"),
                    content=data.get("content", ""),
                    doc_type=data.get("doc_type", "standard"),
                    channel="TCP",
                    client_name=data.get("client_name"),
                    amount_str=data.get("amount_str"),
                    pages=int(data.get("pages", 1)),
                    should_crash=bool(data.get("should_crash", False)),
                    status=DocumentStatus.INGESTED,
                )

                # Étape 4 : transmission immédiate à l'Orchestrateur via le callback
                self.on_document_received(document)

                # Étape 5 : transmission d'un acquittement (ACK) au client
                ack = json.dumps({
                    "status": "ACCEPTED",
                    "doc_id": document.id,
                    "filename": document.filename,
                }).encode("utf-8")
                ack_header = struct.pack("!I", len(ack))
                sock.sendall(ack_header + ack)

        except (ConnectionResetError, BrokenPipeError, socket.timeout):
            # Déconnexion normale ou expiration du timeout client
            pass
        except Exception as exc:
            logger.debug("Exception client TCP %s: %s", addr, exc)
        finally:
            # Nettoyage et fermeture systématique de la ressource socket
            with self._active_connections_lock:
                self._active_connections.discard(sock)
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                sock.close()
            except Exception:
                pass

    def _recv_exact(self, sock: socket.socket, n_bytes: int) -> Optional[bytes]:
        """Lit exactement n octets depuis la socket de flux TCP en accumulant les chunks."""
        buffer = bytearray()
        while len(buffer) < n_bytes:
            chunk = sock.recv(n_bytes - len(buffer))
            if not chunk:
                return None  # Déconnexion inattendue avant réception totale
            buffer.extend(chunk)
        return bytes(buffer)

    def stop(self) -> None:
        """Fermeture propre de la socket d'écoute et de toutes les connexions clientes actives."""
        if not self._is_running:
            return

        logger.info("Arrêt du serveur TCP d'ingestion...")
        self._is_running = False

        if self._server_socket:
            try:
                self._server_socket.close()
            except Exception:
                pass

        with self._active_connections_lock:
            for sock in list(self._active_connections):
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                    sock.close()
                except Exception:
                    pass
            self._active_connections.clear()

        if self._listener_thread and self._listener_thread.is_alive():
            self._listener_thread.join(timeout=1.5)

        logger.info("Serveur TCP arrêté.")


# Alias pour faciliter l'adoption du nom explicite
ThreadedTCPServer = ThreadedSocketServer
