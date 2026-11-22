# ----------------------------------------------------------------------
# models.py – Data model definitions for DocuFlow
# ----------------------------------------------------------------------
"""Modèles de données du système DocuFlow.


Définit les structures de données partagées : documents, résultats de calcul,
états de santé des workers et métriques système.
"""

from dataclasses import dataclass, field
from enum import Enum
import time
from typing import Any, Dict, List, Optional
import uuid


class DocumentStatus(str, Enum):
    """Cycle de vie d'un document dans le pipeline."""
    STAGED = "STAGED"         # En attente : uploadé mais pas encore soumis à l'OCR
    INGESTED = "INGESTED"
    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    INDEXED = "INDEXED"       # Traité avec succès
    DUPLICATE = "DUPLICATE"   # Détecté comme doublon (SHA-256 identique)
    FAILED = "FAILED"         # Erreur d'extraction / crash


class WorkerState(str, Enum):
    """État d'un worker multiprocessing."""
    STARTING = "STARTING"
    IDLE = "IDLE"
    BUSY = "BUSY"
    CRASHED = "CRASHED"
    RESTARTING = "RESTARTING"
    STOPPED = "STOPPED"


@dataclass
class Document:
    """Document soumis au système DocuFlow."""
    id: str = field(default_factory=lambda: str(uuid.uuid4())[:8])
    filename: str = "doc_inconnu.txt"
    source_path: str = ""                 # Chemin absolu du fichier original (image/PDF/txt)
    content: str = ""
    doc_type: str = "standard"
    pages: int = 1
    channel: str = "TCP"                  # "TCP", "Dossier", "UDP", "Web"
    client_name: Optional[str] = None     # ex: "Peugeot", "Renault", "Ahmed"
    amount_str: Optional[str] = None      # ex: "174,00 €"
    size_kb: int = 12                     # Taille simulée en Ko
    created_at: float = field(default_factory=time.time)
    status: DocumentStatus = DocumentStatus.INGESTED
    should_crash: bool = False            # Provoque délibérément un crash worker pour la démo

    def to_dict(self) -> Dict[str, Any]:
        """Sérialisation en dictionnaire JSON-compatible."""
        return {
            "id": self.id,
            "filename": self.filename,
            "content": self.content[:100] + ("..." if len(self.content) > 100 else ""),
            "doc_type": self.doc_type,
            "pages": self.pages,
            "channel": self.channel,
            "client_name": self.client_name,
            "amount_str": self.amount_str,
            "size_kb": self.size_kb,
            "created_at": self.created_at,
            "status": self.status.value,
            "should_crash": self.should_crash,
            "source_path": self.source_path,
        }


@dataclass
class ProcessingResult:
    """Résultat des traitements CPU lourds d'un document."""
    doc_id: str
    filename: str
    worker_id: int
    worker_pid: int
    status: DocumentStatus
    execution_time_ms: float
    channel: str = "TCP"
    client_name: Optional[str] = None
    amount_str: Optional[str] = None
    size_kb: int = 12
    extracted_keywords: List[str] = field(default_factory=list)
    word_count: int = 0
    checksum_sha256: str = ""
    ocr_confidence: float = 0.0
    ocr_text: str = ""
    error_message: Optional[str] = None
    processed_at: float = field(default_factory=time.time)

    def to_dict(self) -> Dict[str, Any]:
        """Sérialisation en dictionnaire."""
        return {
            "doc_id": self.doc_id,
            "filename": self.filename,
            "worker_id": self.worker_id,
            "worker_pid": self.worker_pid,
            "status": self.status.value,
            "channel": self.channel,
            "client_name": self.client_name,
            "amount_str": self.amount_str,
            "size_kb": self.size_kb,
            "execution_time_ms": round(self.execution_time_ms, 2),
            "extracted_keywords": self.extracted_keywords,
            "word_count": self.word_count,
            "checksum_sha256": self.checksum_sha256,
            "ocr_confidence": round(self.ocr_confidence, 2),
            "ocr_text": self.ocr_text[:2000] + ("..." if len(self.ocr_text) > 2000 else ""),
            "error_message": self.error_message,
            "processed_at": self.processed_at,
        }


@dataclass
class WorkerHealth:
    """Télémétrie de supervision d'un worker de calcul."""
    worker_id: int
    pid: int
    state: WorkerState = WorkerState.STARTING
    tasks_completed: int = 0
    current_doc_id: Optional[str] = None
    last_heartbeat: float = field(default_factory=time.time)
    restarts_count: int = 0

    def to_dict(self) -> Dict[str, Any]:
        """Sérialisation en dictionnaire."""
        return {
            "worker_id": self.worker_id,
            "pid": self.pid,
            "state": self.state.value,
            "tasks_completed": self.tasks_completed,
            "current_doc_id": self.current_doc_id,
            "last_heartbeat": round(self.last_heartbeat, 2),
            "restarts_count": self.restarts_count,
        }


@dataclass
class SystemMetrics:
    """Métriques globales pour le tableau de bord et l'audit."""
    total_ingested: int = 0
    total_processed: int = 0
    total_failed: int = 0
    total_staged: int = 0         # Documents en zone d'attente OCR (STAGED)
    queue_pending: int = 0
    active_workers: int = 0
    crashed_workers: int = 0
    index_document_count: int = 0
    lock_enabled: bool = True
    race_condition_gap: int = 0
    throughput_docs_sec: float = 0.0

    def to_dict(self) -> Dict[str, Any]:
        """Sérialisation en dictionnaire."""
        return {
            "total_ingested": self.total_ingested,
            "total_processed": self.total_processed,
            "total_failed": self.total_failed,
            "total_staged": self.total_staged,
            "queue_pending": self.queue_pending,
            "active_workers": self.active_workers,
            "crashed_workers": self.crashed_workers,
            "index_document_count": self.index_document_count,
            "lock_enabled": self.lock_enabled,
            "race_condition_gap": self.race_condition_gap,
            "throughput_docs_sec": round(self.throughput_docs_sec, 2),
        }
