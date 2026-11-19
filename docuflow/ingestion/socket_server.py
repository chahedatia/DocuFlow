"""Module de compatibilité d'ingestion réseau Sockets (TCP et UDP).

Ce fichier réexporte les serveurs spécialisés désormais séparés dans :
- docuflow.ingestion.tcp_server (ThreadedSocketServer / ThreadedTCPServer)
- docuflow.ingestion.udp_server (ThreadedUDPServer)
"""

from docuflow.ingestion.tcp_server import ThreadedSocketServer, ThreadedTCPServer
from docuflow.ingestion.udp_server import ThreadedUDPServer

__all__ = [
    "ThreadedSocketServer",
    "ThreadedTCPServer",
    "ThreadedUDPServer",
]
