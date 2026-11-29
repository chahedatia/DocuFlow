#!/usr/bin/env python3
"""Utilitaire CLI pour consulter le résultat OCR d'un document.

Usage:
    python3 -m docuflow.tools.show_ocr <id_ou_nom_du_fichier>
"""
import json
from pathlib import Path
import sys

def main():
    if len(sys.argv) < 2:
        print("Usage: python3 -m docuflow.tools.show_ocr <doc_id ou nom_du_fichier>")
        sys.exit(1)

    target = sys.argv[1].strip().lower()
    audit_file = Path(__file__).resolve().parents[2] / "data" / "logs" / "audit.log"

    if not audit_file.exists():
        print(f"Erreur : Le fichier de journal {audit_file} n'existe pas.")
        sys.exit(1)

    found_doc = None
    with open(audit_file, "r", encoding="utf-8") as f:
        for line in reversed(f.readlines()):
            line = line.strip()
            if not line:
                continue
            try:
                entry = json.loads(line)
                if entry.get("event") == "DOCUMENT_PROCESSED":
                    details = entry.get("details", {})
                    doc_id = str(details.get("doc_id", "")).lower()
                    filename = str(details.get("filename", "")).lower()
                    if target in doc_id or target in filename:
                        found_doc = details
                        break
            except Exception:
                continue

    if not found_doc:
        print(f"❌ Aucun résultat OCR trouvé pour : '{target}'")
        sys.exit(1)

    conf = round(found_doc.get("ocr_confidence", 0.0) * 100, 1)
    status_icon = "🟢" if conf >= 75 else "🟡"

    print("\n" + "=" * 55)
    print(f"  📄 RÉSULTAT OCR DOCUFLOW : {found_doc.get('filename')}")
    print("=" * 55)
    print(f"  ID Document      : {found_doc.get('doc_id')}")
    print(f"  Statut           : {found_doc.get('status')} ({found_doc.get('channel')})")
    print(f"  Worker assigné   : Worker-{found_doc.get('worker_id')} (PID {found_doc.get('worker_pid')})")
    print(f"  Temps d'analyse  : {found_doc.get('execution_time_ms')} ms")
    print(f"  Précision OCR    : {status_icon} {conf}% de confiance")
    print(f"  Mots-clés indexés: {', '.join(found_doc.get('extracted_keywords', []))}")
    print(f"  Empreinte SHA-256: {str(found_doc.get('checksum_sha256', ''))[:16]}…")
    print("-" * 55)
    print("  📝 TEXTE COMPLET EXTRAIT :")
    print("-" * 55)
    print(found_doc.get("ocr_text", "(Aucun texte extrait)"))
    print("=" * 55 + "\n")

if __name__ == "__main__":
    main()
