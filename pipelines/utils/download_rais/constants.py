"""
Constantes compartilhadas pelos datasets que baixam microdados do FTP do
PDET/MTE (RAIS, RAIS trabalho doméstico).
"""

from enum import Enum


class constants(Enum):
    """Constantes de download e leitura em chunks."""

    CHUNK_SIZE = 1_000_000
    FTP_HOST = "ftp.mtps.gov.br"
    FTP_TIMEOUT = 1600
    FTP_BLOCKSIZE = 1_048_576
    FTP_LOG_INTERVAL = 50 * 1024 * 1024
    FTP_MAX_RETRIES = 3
