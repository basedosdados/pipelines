"""
Funções compartilhadas pelos datasets que baixam microdados do FTP do PDET/MTE.

Sem decorators do Prefect: as tasks que usam estas funções ficam em
`pipelines.utils.download_rais.tasks`.
"""

import contextlib
import ftplib
from collections.abc import Callable, Sequence
from pathlib import Path

import pandas as pd
import py7zr

from pipelines.utils.download_rais.constants import constants
from pipelines.utils.utils import log

_MB = 1_048_576


def connect_ftp(
    ftp_host: str,
    remote_dir: str,
    ftp_timeout: int = constants.FTP_TIMEOUT.value,
) -> ftplib.FTP:
    """Abre uma conexão anônima no FTP e entra em `remote_dir`.

    Args:
        ftp_host: Host do FTP.
        remote_dir: Diretório remoto completo a ser usado como cwd.
        ftp_timeout: Timeout da conexão, em segundos.

    Returns:
        Conexão FTP já posicionada em `remote_dir`.
    """
    ftp = ftplib.FTP(ftp_host, timeout=ftp_timeout)
    ftp.login()
    ftp.encoding = "latin-1"
    ftp.cwd(remote_dir)
    return ftp


def progress_callback(
    f,
    filename: str,
    offset: int,
    total: int | None,
    log_interval: int = constants.FTP_LOG_INTERVAL.value,
) -> Callable[[bytes], None]:
    """Cria o callback do `retrbinary`: grava o chunk e loga o progresso.

    Args:
        f: Arquivo aberto em modo binário.
        filename: Nome do arquivo, usado nos logs.
        offset: Bytes já baixados antes desta tentativa.
        total: Tamanho total remoto, ou None se desconhecido.
        log_interval: Intervalo de bytes entre os logs.

    Returns:
        Callback a ser passado para `ftp.retrbinary`.
    """
    downloaded = [offset]
    since_last = [0]

    def _cb(chunk: bytes) -> None:
        f.write(chunk)
        downloaded[0] += len(chunk)
        since_last[0] += len(chunk)
        if since_last[0] >= log_interval:
            since_last[0] = 0
            mb = downloaded[0] / _MB
            if total:
                pct = downloaded[0] / total * 100
                log(
                    f"{filename}: {mb:.0f} MB / {total / _MB:.0f} MB ({pct:.1f}%)"
                )
            else:
                log(f"{filename}: {mb:.0f} MB downloaded")

    return _cb


def download_rais_file(
    ftp: ftplib.FTP,
    filename: str,
    local_dir: Path,
    blocksize: int = constants.FTP_BLOCKSIZE.value,
    log_interval: int = constants.FTP_LOG_INTERVAL.value,
) -> tuple[bool, dict | None]:
    """Baixa e extrai um arquivo .7z do FTP.

    Assume que `ftp` já está no diretório remoto correto. Usa REST STREAM para
    retomar downloads parciais quando o servidor suporta. Em falha, preserva o
    arquivo parcial para a próxima tentativa.

    Args:
        ftp: Conexão FTP posicionada no diretório do arquivo.
        filename: Nome do .7z remoto.
        local_dir: Diretório local de destino e extração.
        blocksize: Tamanho do bloco do `retrbinary`.
        log_interval: Intervalo de bytes entre os logs de progresso.

    Returns:
        Tupla `(sucesso, info_do_erro)`; `info_do_erro` é None em sucesso.
    """
    local_7z = local_dir / filename
    extracted_name = filename.replace(".7z", "")

    offset = local_7z.stat().st_size if local_7z.exists() else 0
    mode = "ab" if offset else "wb"

    try:
        total = ftp.size(filename)
    except Exception:
        total = None

    total_mb = f"{total / _MB:.0f} MB" if total else "unknown size"
    if offset:
        log(f"Resuming {filename} from {offset / _MB:.0f} MB ({total_mb})")
    else:
        log(f"Starting {filename} ({total_mb})")

    try:
        with open(local_7z, mode) as f:
            ftp.retrbinary(
                f"RETR {filename}",
                progress_callback(f, filename, offset, total, log_interval),
                blocksize=blocksize,
                rest=offset or None,
            )
    except Exception as e:
        log(f"Download failed for {filename} at offset {offset:,}: {e}")
        return False, {"file": filename, "error": str(e)}

    try:
        with py7zr.SevenZipFile(local_7z, mode="r") as archive:
            archive.extractall(path=local_dir)
        local_7z.unlink(missing_ok=True)
        log(f"Downloaded and extracted {filename}")
        return True, None
    except py7zr.exceptions.Bad7zFile as e:
        log(f"Corrupt archive {filename}: {e}")
        local_7z.unlink(missing_ok=True)
        (local_dir / extracted_name).unlink(missing_ok=True)
        return False, {"file": filename, "error": str(e)}


def download_files_with_retry(
    ftp: ftplib.FTP,
    ftp_host: str,
    remote_dir: str,
    filenames: Sequence[str],
    local_dir: Path,
    label: str,
    max_retries: int = constants.FTP_MAX_RETRIES.value,
    blocksize: int = constants.FTP_BLOCKSIZE.value,
    ftp_timeout: int = constants.FTP_TIMEOUT.value,
    log_interval: int = constants.FTP_LOG_INTERVAL.value,
) -> list[dict]:
    """Baixa vários .7z, com retentativas e reconexão a cada falha.

    Fecha `ftp` ao final.

    Args:
        ftp: Conexão FTP já posicionada em `remote_dir`.
        ftp_host: Host, usado para reconectar.
        remote_dir: Diretório remoto, usado para reconectar.
        filenames: Arquivos .7z a baixar.
        local_dir: Diretório local de destino.
        label: Texto que identifica a carga nas mensagens (ex.: tabela e ano).
        max_retries: Tentativas por arquivo.
        blocksize: Tamanho do bloco do `retrbinary`.
        ftp_timeout: Timeout da conexão, em segundos.
        log_interval: Intervalo de bytes entre os logs de progresso.

    Returns:
        Lista com o erro de cada arquivo que esgotou as tentativas.

    Raises:
        RuntimeError: Se nenhum arquivo foi baixado.
    """
    local_dir.mkdir(parents=True, exist_ok=True)

    failed: list[dict] = []
    success_count = 0

    for filename in filenames:
        last_err = None
        for attempt in range(1, max_retries + 1):
            ok, err = download_rais_file(
                ftp,
                filename,
                local_dir,
                blocksize=blocksize,
                log_interval=log_interval,
            )
            if ok:
                success_count += 1
                last_err = None
                break

            last_err = err
            log(
                f"Attempt {attempt}/{max_retries} failed for {filename}: {err}"
            )

            if attempt < max_retries:
                with contextlib.suppress(Exception):
                    ftp.quit()
                ftp = connect_ftp(ftp_host, remote_dir, ftp_timeout)

        if last_err is not None:
            failed.append(last_err)
            log(f"All {max_retries} attempts failed for {filename}")

    with contextlib.suppress(Exception):
        ftp.quit()

    if success_count == 0:
        raise RuntimeError(
            f"No files downloaded successfully for {label}. Failures: {failed}"
        )

    log(f"Downloaded {success_count}/{len(filenames)} files for {label}")
    return failed


def detect_data_files(directory: Path) -> list[Path]:
    """Lista os arquivos extraídos (.comt a partir de 2024, .txt antes).

    Args:
        directory: Diretório com os arquivos extraídos.

    Returns:
        Arquivos de dados, ordenados por caminho.

    Raises:
        FileNotFoundError: Se não há .comt nem .txt em `directory`.
    """
    files = sorted(
        f
        for f in Path(directory).rglob("*")
        if f.is_file() and f.suffix.lower() in (".comt", ".txt")
    )
    if not files:
        raise FileNotFoundError(f"No .comt or .txt file found in {directory}")
    return files


def fill_absent_columns(
    df: pd.DataFrame,
    vars_list: list[str],
    absent_in_source: tuple[str, ...],
    csv_file: Path,
) -> None:
    """Emite as colunas sabidamente ausentes como vazias e falha nas demais.

    Uma coluna não resolvida não pode ser preenchida em silêncio.

    Args:
        df: Chunk já renomeado, alterado no lugar.
        vars_list: Colunas que a saída precisa ter.
        absent_in_source: Colunas conhecidas como ausentes, emitidas vazias.
        csv_file: Arquivo de origem, citado na mensagem de erro.

    Raises:
        ValueError: Se falta uma coluna fora de `absent_in_source`.
    """
    missing = [
        var
        for var in vars_list
        if var not in df.columns and var not in absent_in_source
    ]
    if missing:
        raise ValueError(
            f"Colunas ausentes após o rename em {csv_file.name}: {missing}. "
            f"Cabeçalhos lidos: {sorted(df.columns)}"
        )

    for var in absent_in_source:
        if var not in df.columns:
            df[var] = ""
