import json
import socket
import threading

from docuflow.models import Document, DocumentStatus


class ThreadedSocketServer(threading.Thread):
    """Serveur TCP concurrent : un thread (exécutant) par client connecté."""

    def __init__(self, config, on_document_received):
        threading.Thread.__init__(self)
        self.config = config
        self.on_document_received = on_document_received
        self._arret = False          # variable d'arrêt
        self.daemon = True           # thread démon
        self.serveur = None

    def run(self):
        # Étapes 1 à 3 : créer la socket, la lier, la mettre en écoute (diapos 190-192)
        self.serveur = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.serveur.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1) #réutiliser immédiatement une adresse IP et un port TCP qui viennent d'être fermés, même si le système d'exploitation les garde encore en état TIME_WAIT.
        self.serveur.bind((self.config.SOCKET_HOST, self.config.SOCKET_PORT)) #associe le socket du serveur à l'adresse IP (SOCKET_HOST) et au port (SOCKET_PORT) définis dans la configuration
        self.serveur.listen(self.config.SOCKET_BACKLOG)
        print("Serveur TCP à l'écoute sur", self.config.SOCKET_HOST, self.config.SOCKET_PORT)

        # Veilleur : attend les clients sur accept() (diapo 206)
        while not self._arret:
            try:
                client, infosClient = self.serveur.accept()
            except OSError:
                break   # la socket a été fermée par stop()

            
            th = threading.Thread(target=self.traiter_client,
                                  args=(client, infosClient),
                                  daemon=True)
            th.start()

        print("Serveur TCP arrêté")

    def traiter_client(self, client, infosClient):
        adresseIP = infosClient[0]
        port = str(infosClient[1])
        print("Client connecté :", adresseIP + ":" + port)

        try:
            while not self._arret:
                
                donnees = client.recv(4096)
                if donnees == b"":
                    break   # le client a fermé la connexion

                data = json.loads(donnees.decode("utf-8"))

                # Création du document
                doc = Document(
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

                # Envoi au pipeline
                self.on_document_received(doc)

                # Accusé de réception (ACK) au client
                ack = {"status": "ACCEPTED", "doc_id": doc.id, "filename": doc.filename}
                client.send(json.dumps(ack).encode("utf-8"))

        except Exception as e:
            print("Erreur avec le client", adresseIP + ":" + port, ":", e)

        print("Connexion fermée avec", adresseIP + ":" + port)
        client.close()

    def stop(self):
        self._arret = True
        # Fermer la socket d'écoute fait sortir le veilleur de accept()
        if self.serveur is not None:
            self.serveur.close()


ThreadedTCPServer = ThreadedSocketServer