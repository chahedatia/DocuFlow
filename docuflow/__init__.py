# ----------------------------------------------------------------------
# __init__.py – Package metadata and public API for DocuFlow
# ----------------------------------------------------------------------
"""DocuFlow: Plateforme Concurrente de Traitement et d'Ingestion Documentaire.

Couvre Multithreading, Multiprocessing, Asyncio et Sockets réseau.
"""

__version__ = "1.0.0"
__author__ = "DocuFlow Core Team"

from docuflow.config import DocuFlowConfig, config
from docuflow.models import Document, DocumentStatus, ProcessingResult
from docuflow.orchestrator import DocuFlowOrchestrator

__all__ = [
    "DocuFlowConfig",
    "config",
    "Document",
    "DocumentStatus",
    "ProcessingResult",
    "DocuFlowOrchestrator",
]
