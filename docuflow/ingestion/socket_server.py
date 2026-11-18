"""Serveurs d'ingestion réseau multi-threadés (Sockets TCP & UDP).

1. Serveur TCP (socket.SOCK_STREAM) : Protocole fiable orienté connexion avec trames
   délimitées par préfixe de 4 octets. Idéal pour les gros documents (factures, contrats PDF).
2. Serveur UDP (socket.SOCK_DGRAM) : Protocole sans connexion par datagrammes rapides.
   Idéal pour les flux légers haute fréquence (tickets de caisse, bornes de péage, capteurs IoT).
"""

import json
import logging
import socket
import struct
import threading
import time
from typing import Callable, Optional

from docuflow.config import DocuFlowConfig
from docuflow.models import Document, DocumentStatus

logger = logging.getLogger("DocuFlow.SocketServer")


class ThreadedSocketServer:
    """Serveur TCP concurrent avec gestion propre des connexions et threads de service."""

    def __init__(
        self,
        config: DocuFlowConfig,
        on_document_received: Callable[[Document], None],
    ) -> None:
        self.config = config
        self.on_document_received = on_document_received

        self._server_socket: Optional[socket.socket] = None
        self._is_running = False
        self._listener_thread: Optional[threading.Thread] = None
        self._active_connections_lock = threading.Lock()
        self._active_connections: set[socket.socket] = set()

    def start(self) -> None:
        """Initialise la socket TCP d'écoute et démarre le thread d'acceptation."""
        if self._is_running:
            return

        self._is_running = True
        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_socket.bind((self.config.SOCKET_HOST, self.config.SOCKET_PORT))
        self._server_socket.listen(self.config.SOCKET_BACKLOG)
        self._server_socket.settimeout(1.0)

        self._listener_thread = threading.Thread(
            target=self._accept_loop,
            name="TCPServerListenerThread",
            daemon=True,
        )
        self._listener_thread.start()
        logger.info(
            "Serveur TCP d'ingestion à l'écoute sur %s:%d (Flux fiables : factures, contrats)",
            self.config.SOCKET_HOST, self.config.SOCKET_PORT
        )

    def _accept_loop(self) -> None:
        """Boucle acceptant les nouvelles connexions TCP."""
        while self._is_running:
            try:
                client_sock, client_addr = self._server_socket.accept()
                with self._active_connections_lock:
                    self._active_connections.add(client_sock)

                client_thread = threading.Thread(
                    target=self._handle_client,
                    args=(client_sock, client_addr),
                    name=f"ClientWorker-{client_addr[0]}:{client_addr[1]}",
                    daemon=True,
                )
                client_thread.start()

            except socket.timeout:
                continue
            except OSError:
                break
            except Exception as exc:
                if self._is_running:
                    logger.error("Erreur acceptation socket TCP: %s", exc)

    def _handle_client(self, sock: socket.socket, addr: tuple) -> None:
        """Traite les trames transmises par un client TCP."""
        sock.settimeout(self.config.SOCKET_TIMEOUT)
        try:
            while self._is_running:
                header = self._recv_exact(sock, 4)
                if not header:
                    break

                msg_len = struct.unpack("!I", header)[0]
                if msg_len > 10 * 1024 * 1024:
                    logger.warning("Trame rejetée (taille excessive: %d octets) de %s", msg_len, addr)
                    break

                payload_bytes = self._recv_exact(sock, msg_len)
                if not payload_bytes:
                    break

                payload_str = payload_bytes.decode("utf-8", errors="replace")
                data = json.loads(payload_str)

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

                self.on_document_received(document)

                ack = json.dumps({
                    "status": "ACCEPTED",
                    "doc_id": document.id,
                    "filename": document.filename,
                }).encode("utf-8")
                ack_header = struct.pack("!I", len(ack))
                sock.sendall(ack_header + ack)

        except (ConnectionResetError, BrokenPipeError, socket.timeout):
            pass
        except Exception as exc:
            logger.debug("Exception client TCP %s: %s", addr, exc)
        finally:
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
        """Lit exactement n octets depuis la socket TCP."""
        buffer = bytearray()
        while len(buffer) < n_bytes:
            chunk = sock.recv(n_bytes - len(buffer))
            if not chunk:
                return None
            buffer.extend(chunk)
        return bytes(buffer)

    def stop(self) -> None:
        """Fermeture propre de la socket d'écoute et de toutes les connexions actives."""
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


class ThreadedUDPServer:
    """Serveur UDP léger pour l'ingestion haute fréquence de datagrammes (Tickets de caisse, bornes)."""

    def __init__(
        self,
        config: DocuFlowConfig,
        on_document_received: Callable[[Document], None],
    ) -> None:
        self.config = config
        self.on_document_received = on_document_received

        self._udp_socket: Optional[socket.socket] = None
        self._is_running = False
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        """Démarre l'écoute des datagrammes UDP sur un thread dédié."""
        if self._is_running:
            return

        self._is_running = True
        self._udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._udp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._udp_socket.bind((self.config.SOCKET_HOST, self.config.UDP_PORT))
        self._udp_socket.settimeout(1.0)

        self._thread = threading.Thread(
            target=self._listen_loop,
            name="UDPServerThread",
            daemon=True,
        )
        self._thread.start()
        logger.info(
            "Serveur UDP d'ingestion à l'écoute sur %s:%d (Flux rapides : tickets, bornes)",
            self.config.SOCKET_HOST, self.config.UDP_PORT
        )

    def _listen_loop(self) -> None:
        """Boucle de réception des datagrammes UDP sans connexion."""
        while self._is_running:
            try:
                data, addr = self._udp_socket.recvfrom(65535)
                payload_str = data.decode("utf-8", errors="replace")

                try:
                    payload = json.loads(payload_str)
                except Exception:
                    payload = {"content": payload_str}

                # Création automatique du document type ticket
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

                self.on_document_received(doc)

            except socket.timeout:
                continue
            except OSError:
                break
            except Exception as exc:
                if self._is_running:
                    logger.debug("Exception serveur UDP: %s", exc)

    def stop(self) -> None:
        """Fermeture propre de la socket UDP."""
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
