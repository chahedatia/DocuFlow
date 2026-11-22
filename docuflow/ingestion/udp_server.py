import json
import socket
import threading
import time

from docuflow.models import Document, DocumentStatus


class ThreadedUDPServer(threading.Thread):
    """Serveur UDP : un seul thread reçoit tous les datagrammes."""

    def __init__(self, config, on_document_received):
        threading.Thread.__init__(self)
        self.config = config
        self.on_document_received = on_document_received
        self._arret = False          # variable d'arrêt
        self.daemon = True           # thread démon
        self.serveur = None

    def run(self):
        # Créer une socket datagramme (diapos 219-220)
        self.serveur = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.serveur.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.serveur.bind((self.config.SOCKET_HOST, self.config.UDP_PORT))
        print("Serveur UDP à l'écoute sur", self.config.SOCKET_HOST, self.config.UDP_PORT)

        while not self._arret:
            try:
                # Réception d'un datagramme : données + adresse du client
                msg, address = self.serveur.recvfrom(4096)
            except OSError:
                break   # la socket a été fermée par stop()

            try:
                texte = msg.decode("utf-8")

                # JSON si possible, sinon texte brut
                try:
                    payload = json.loads(texte)
                except Exception:
                    payload = {"content": texte}

                # Création du document de type "ticket"
                nom_defaut = "ticket_borne_" + str(int(time.time() * 1000) % 10000) + ".txt"
                doc = Document(
                    id=payload.get("id") or Document().id,
                    filename=payload.get("filename", nom_defaut),
                    content=payload.get("content", "Ticket horodaté de transaction automatique borne."),
                    doc_type="ticket",
                    channel="UDP",
                    client_name=payload.get("client_name", "Borne"),
                    size_kb=max(1, len(msg) // 1024),
                    pages=1,
                    status=DocumentStatus.INGESTED,
                )

                # Envoi au pipeline
                self.on_document_received(doc)

            except Exception as e:
                print("Erreur datagramme de", address, ":", e)

        print("Serveur UDP arrêté")

    def stop(self):
        self._arret = True
        # Fermer la socket fait sortir le thread de recvfrom()
        if self.serveur is not None:
            self.serveur.close()