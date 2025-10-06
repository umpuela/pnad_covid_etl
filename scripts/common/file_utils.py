import io
import logging
import zipfile


def extract_first_file_from_zip(zip_content: bytes, suffix: str) -> bytes | None:
    """
    Descompacta um arquivo ZIP em memória e extrai o conteúdo do primeiro
    arquivo encontrado que corresponda a um determinado sufixo.

    Args:
        zip_content (bytes): O conteúdo binário bruto de um arquivo .zip.
        suffix (str): O sufixo do arquivo a ser extraído (ex: ".csv", ".json").

    Returns:
        bytes | None: O conteúdo binário do arquivo encontrado, ou None
            se nenhum arquivo correspondente for achado.
    """
    try:
        with io.BytesIO(zip_content) as buffer:
            with zipfile.ZipFile(buffer, "r") as zf:
                file_to_extract = next(
                    (n for n in zf.namelist() if n.lower().endswith(suffix.lower())),
                    None,
                )
                if file_to_extract:
                    return zf.read(file_to_extract)
        logging.warning(f"Nenhum arquivo '{suffix}' encontrado dentro do arquivo ZIP.")
        return None
    except Exception as e:
        logging.error(f"Falha ao descompactar um arquivo ZIP: {e}", exc_info=True)
        return None
