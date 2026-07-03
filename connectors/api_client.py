"""
api_client.py
-------------
Clientes HTTP para as APIs públicas do IBGE e SIDRA.

Hierarquia de classes:
    BaseAPIClient          — Session, retry, timeout, logging, exceções
    ├── IBGEClient         — /localidades, /agregados
    ├── SIDRAClient        — /values (tabelas SIDRA parametrizadas)
    └── ArbovirosesClient  — ZIPs anuais de arboviroses (SINAN) no S3 do Min. Saúde

Exceções próprias:
    APIClientError         — base de todas as exceções deste módulo
    ├── APIHTTPError       — resposta HTTP com status de erro (4xx / 5xx)
    ├── APITimeoutError    — timeout atingido após os retries
    └── APIConnectionError — falha de rede / DNS
"""

from __future__ import annotations

import io
import json
import logging
import time
import zipfile
from abc import ABC, abstractmethod
from typing import Any, Iterator

import ijson
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from config.config import (
    ARBOVIROSES_REQUEST_TIMEOUT,
    ARBOVIROSES_S3_BASE_URL,
    IBGE_BASE_URL,
    REQUEST_BACKOFF_FACTOR,
    REQUEST_MAX_RETRIES,
    REQUEST_TIMEOUT,
    SIDRA_BASE_URL,
)

logger = logging.getLogger(__name__)

__all__ = [
    "APIClientError",
    "APIHTTPError",
    "APITimeoutError",
    "APIConnectionError",
    "ArbovirosesClient",
    "IBGEClient",
    "SIDRAClient",
]


# ---------------------------------------------------------------------------
# Hierarquia de exceções
# ---------------------------------------------------------------------------

class APIClientError(Exception):
    """Base para todas as exceções de clientes HTTP deste projeto."""


class APIHTTPError(APIClientError):
    """
    Lançada quando o servidor retorna um status de erro HTTP (4xx ou 5xx).

    Atributos:
        status_code : código HTTP retornado (ex: 404, 500).
        url         : URL que causou o erro.
    """

    def __init__(self, status_code: int, url: str, message: str = "") -> None:
        self.status_code = status_code
        self.url = url
        super().__init__(message or f"HTTP {status_code} ao acessar {url}")


class APITimeoutError(APIClientError):
    """Lançada quando o timeout é atingido, mesmo após os retries."""


class APIConnectionError(APIClientError):
    """Lançada quando não é possível estabelecer conexão (rede, DNS)."""


# ---------------------------------------------------------------------------
# Base
# ---------------------------------------------------------------------------

class BaseAPIClient(ABC):
    """
    Classe base para clientes HTTP do projeto.

    Gerencia:
      - Ciclo de vida da requests.Session
      - Política de retry com backoff exponencial
      - Timeout por requisição
      - Logging estruturado de cada chamada
      - Conversão de exceções do requests em APIClientError

    Uso como context manager (recomendado):
        with IBGEClient() as client:
            data = client.get_estados()
    """

    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")
        self._session: requests.Session = self._build_session()
        logger.debug("%s inicializado | base_url=%s", self.__class__.__name__, self.base_url)

    # -- Session -------------------------------------------------------------

    def _build_session(self) -> requests.Session:
        """
        Cria e configura a requests.Session com política de retry.

        Política de retry:
          - total            : número máximo de tentativas (REQUEST_MAX_RETRIES).
          - backoff_factor   : fator de espera entre tentativas. Com fator 0.5,
                               as esperas são 0s, 0.5s, 1s, 2s, 4s...
          - status_forcelist : códigos HTTP que disparam retry automático.
                               429 = rate limit; 5xx = erros do servidor.
          - allowed_methods  : apenas GET é idempotente e seguro para retry.

        Returns:
            requests.Session configurada e pronta para uso.
        """
        session = requests.Session()

        retry_policy = Retry(
            total=REQUEST_MAX_RETRIES,
            backoff_factor=REQUEST_BACKOFF_FACTOR,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"],
            raise_on_status=False,
        )

        adapter = HTTPAdapter(max_retries=retry_policy)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        session.headers.update({
            "Accept": "application/json",
            "User-Agent": "bronze-zone-pipeline/1.0",
        })

        return session

    # -- Método de requisição ------------------------------------------------

    def _get(
        self,
        endpoint: str,
        params: dict[str, Any] | None = None,
        full_url: str | None = None,
    ) -> Any:
        """
        Executa uma requisição GET autenticada e retorna o JSON decodificado.

        Aceita `full_url` para URLs já montadas externamente (usado pelo
        SIDRAClient, que constrói URLs com caminhos parametrizados no path).

        Fluxo:
            1. Monta a URL (endpoint relativo ou full_url)
            2. Executa GET com timeout
            3. Loga status e tempo de resposta
            4. Verifica status HTTP (raise_for_status)
            5. Decodifica e retorna o JSON
            6. Converte exceções do requests em APIClientError

        Args:
            endpoint : caminho relativo à base_url (ex: "/localidades/estados").
            params   : query string como dicionário (ex: {"view": "nivelado"}).
            full_url : URL completa. Quando informada, `endpoint` é ignorado.

        Returns:
            Any: conteúdo JSON decodificado (dict, list, etc.).

        Raises:
            APIHTTPError       : status HTTP de erro após todos os retries.
            APITimeoutError    : timeout atingido.
            APIConnectionError : falha de rede.
            APIClientError     : demais erros inesperados.
        """
        url = full_url or f"{self.base_url}/{endpoint.lstrip('/')}"
        start = time.monotonic()

        logger.debug("→ GET %s | params=%s", url, params)

        try:
            response = self._session.get(url, params=params, timeout=REQUEST_TIMEOUT)

            elapsed = time.monotonic() - start
            logger.debug(
                "← %d %s | %.2fs | %s",
                response.status_code,
                response.reason,
                elapsed,
                url,
            )

            response.raise_for_status()
            return response.json()

        except requests.exceptions.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else 0
            body = exc.response.text[:300] if exc.response is not None else ""
            logger.error("HTTP %d ao acessar %s | %s", status, url, body)
            message = f"HTTP {status} ao acessar {url}" + (f" | {body}" if body else "")
            raise APIHTTPError(status_code=status, url=url, message=message) from exc

        except requests.exceptions.Timeout as exc:
            logger.error("Timeout (>%ds) ao acessar %s", REQUEST_TIMEOUT, url)
            raise APITimeoutError(f"Timeout após {REQUEST_TIMEOUT}s: {url}") from exc

        except requests.exceptions.ConnectionError as exc:
            logger.error("Falha de conexão ao acessar %s: %s", url, exc)
            raise APIConnectionError(f"Falha de conexão: {url}") from exc

        except requests.exceptions.RequestException as exc:
            logger.error("Erro inesperado na requisição para %s: %s", url, exc)
            raise APIClientError(f"Erro inesperado: {url}") from exc

    def _get_bytes(self, full_url: str, timeout: int = REQUEST_TIMEOUT) -> bytes:
        """
        Executa um GET e retorna o corpo bruto (bytes), sem decodificar como JSON.

        Usado para baixar arquivos binários (ex: ZIPs). Mesma tradução de exceções
        de _get(), apenas sem a etapa de response.json().

        Args:
            full_url : URL completa a baixar.
            timeout  : timeout em segundos (arquivos grandes podem precisar de mais
                       tempo que REQUEST_TIMEOUT, dimensionado para JSON pequeno).

        Returns:
            bytes: conteúdo bruto da resposta.

        Raises:
            APIHTTPError       : status HTTP de erro.
            APITimeoutError    : timeout atingido.
            APIConnectionError : falha de rede.
            APIClientError     : demais erros inesperados.
        """
        start = time.monotonic()
        logger.debug("→ GET (bytes) %s", full_url)

        try:
            response = self._session.get(full_url, timeout=timeout)

            elapsed = time.monotonic() - start
            logger.debug(
                "← %d %s | %.2fs | %s",
                response.status_code, response.reason, elapsed, full_url,
            )

            response.raise_for_status()
            return response.content

        except requests.exceptions.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else 0
            body = exc.response.text[:300] if exc.response is not None else ""
            logger.error("HTTP %d ao acessar %s | %s", status, full_url, body)
            message = f"HTTP {status} ao acessar {full_url}" + (f" | {body}" if body else "")
            raise APIHTTPError(status_code=status, url=full_url, message=message) from exc

        except requests.exceptions.Timeout as exc:
            logger.error("Timeout (>%ds) ao acessar %s", timeout, full_url)
            raise APITimeoutError(f"Timeout após {timeout}s: {full_url}") from exc

        except requests.exceptions.ConnectionError as exc:
            logger.error("Falha de conexão ao acessar %s: %s", full_url, exc)
            raise APIConnectionError(f"Falha de conexão: {full_url}") from exc

        except requests.exceptions.RequestException as exc:
            logger.error("Erro inesperado na requisição para %s: %s", full_url, exc)
            raise APIClientError(f"Erro inesperado: {full_url}") from exc

    # -- Context Manager -----------------------------------------------------

    def __enter__(self) -> "BaseAPIClient":
        """Suporte a `with Client() as c:`."""
        return self

    def __exit__(self, *_: Any) -> None:
        """Garante o fechamento da Session ao sair do bloco `with`."""
        self.close()

    def close(self) -> None:
        """
        Encerra a Session HTTP e libera conexões do pool.
        Chamar explicitamente quando não usar context manager.
        """
        self._session.close()
        logger.debug("%s: Session encerrada.", self.__class__.__name__)

    # -- Contrato ------------------------------------------------------------

    @abstractmethod
    def health_check(self) -> bool:
        """
        Verifica se a API está acessível.

        Returns:
            bool: True se a API responde corretamente, False caso contrário.
        """


# ---------------------------------------------------------------------------
# IBGE Client
# ---------------------------------------------------------------------------

class IBGEClient(BaseAPIClient):
    """
    Cliente para a API REST do IBGE.

    Documentação oficial:
        https://servicodados.ibge.gov.br/api/docs

    Endpoints implementados:
        GET /localidades/estados                   → lista de UFs
        GET /localidades/estados/{uf}/municipios   → municípios de uma UF
        GET /localidades/municipios                → todos os municípios do Brasil
        GET /agregados                             → catálogo de pesquisas do IBGE
        GET /agregados/{id}/periodos               → períodos disponíveis
    """

    def __init__(self) -> None:
        super().__init__(IBGE_BASE_URL)

    # -- Health Check --------------------------------------------------------

    def health_check(self) -> bool:
        """
        Verifica disponibilidade da API consultando /localidades/estados.
        Retorna True se ao menos um estado for retornado, False caso contrário.
        """
        try:
            data = self._get("/localidades/estados")
            ok = isinstance(data, list) and len(data) > 0
            logger.info("IBGE health_check → %s", "OK" if ok else "FALHA")
            return ok
        except APIClientError as exc:
            logger.error("IBGE health_check falhou: %s", exc)
            return False

    # -- Localidades ---------------------------------------------------------

    def get_estados(self) -> list[dict[str, Any]]:
        """
        Retorna a lista de todos os estados (UFs) do Brasil.

        Endpoint: GET /localidades/estados

        Returns:
            list[dict]: cada item contém id, sigla, nome e região.

        Exemplo de retorno:
            [{"id": 11, "sigla": "RO", "nome": "Rondônia", "regiao": {...}}, ...]
        """
        logger.info("IBGEClient: buscando estados...")
        data: list[dict[str, Any]] = self._get("/localidades/estados")
        logger.info("IBGEClient: %d estado(s) retornado(s).", len(data))
        return data

    def get_municipios_por_uf(self, uf_id: int | str) -> list[dict[str, Any]]:
        """
        Retorna todos os municípios de uma Unidade Federativa.

        Endpoint: GET /localidades/estados/{uf}/municipios

        Args:
            uf_id: código numérico do IBGE (ex: 35 para SP) ou sigla (ex: "SP").

        Returns:
            list[dict]: cada item contém id, nome, microrregião e mesorregião.
        """
        logger.info("IBGEClient: buscando municípios da UF '%s'...", uf_id)
        data: list[dict[str, Any]] = self._get(f"/localidades/estados/{uf_id}/municipios")
        logger.info("IBGEClient: %d município(s) retornado(s) para UF '%s'.", len(data), uf_id)
        return data

    def get_todos_municipios(self) -> list[dict[str, Any]]:
        """
        Retorna todos os municípios do Brasil em uma única chamada.

        Endpoint: GET /localidades/municipios

        Returns:
            list[dict]: lista completa de municípios (~5.570 itens).
        """
        logger.info("IBGEClient: buscando todos os municípios do Brasil...")
        data: list[dict[str, Any]] = self._get("/localidades/municipios")
        logger.info("IBGEClient: %d município(s) retornado(s).", len(data))
        return data

    # -- Agregados -----------------------------------------------------------

    def get_agregados(self) -> list[dict[str, Any]]:
        """
        Retorna o catálogo de pesquisas (agregados) disponíveis no IBGE.

        Endpoint: GET /agregados

        Returns:
            list[dict]: lista de agregados com id e nome da pesquisa.
        """
        logger.info("IBGEClient: buscando catálogo de agregados...")
        data: list[dict[str, Any]] = self._get("/agregados")
        logger.info("IBGEClient: %d agregado(s) retornado(s).", len(data))
        return data

    def get_periodos_agregado(self, agregado_id: int | str) -> list[dict[str, Any]]:
        """
        Retorna os períodos disponíveis para um agregado específico.

        Endpoint: GET /agregados/{agregado}/periodos

        Args:
            agregado_id: código numérico do agregado (ex: 1301 para PNAD).

        Returns:
            list[dict]: lista de períodos com id e literalPeriodo.
        """
        logger.info("IBGEClient: buscando períodos do agregado '%s'...", agregado_id)
        data: list[dict[str, Any]] = self._get(f"/agregados/{agregado_id}/periodos")
        logger.info(
            "IBGEClient: %d período(s) retornado(s) para agregado '%s'.",
            len(data), agregado_id,
        )
        return data


# ---------------------------------------------------------------------------
# SIDRA Client
# ---------------------------------------------------------------------------

class SIDRAClient(BaseAPIClient):
    """
    Cliente para a API SIDRA do IBGE (Sistema IBGE de Recuperação Automática).

    A URL do SIDRA é montada como path (não query string), seguindo o padrão:
        /values/t/{tabela}/n{nivel}/{localidade}/v/{variavel}/p/{periodo}

    Documentação oficial:
        http://api.sidra.ibge.gov.br/

    Endpoints implementados:
        get_tabela()  — consulta genérica e flexível por tabela SIDRA
    """

    # Mapeamento de níveis territoriais para facilitar uso
    NIVEIS = {
        "brasil": "n1",
        "regiao": "n2",
        "estado": "n3",
        "municipio": "n6",
        "mesorregiao": "n7",
        "microrregiao": "n8",
    }

    def __init__(self) -> None:
        super().__init__(SIDRA_BASE_URL)

    # -- Health Check --------------------------------------------------------

    def health_check(self) -> bool:
        """
        Verifica disponibilidade da API SIDRA consultando a tabela 1612
        (Censo Demográfico — população por UF), limitada ao nível Brasil.

        Returns:
            bool: True se a API responde com dados, False caso contrário.
        """
        try:
            data = self.get_tabela(
                tabela="1612",
                nivel="n1",
                localidade="all",
                variavel="allxp",
                periodo="last",
            )
            ok = isinstance(data, list) and len(data) > 0
            logger.info("SIDRA health_check → %s", "OK" if ok else "FALHA")
            return ok
        except APIClientError as exc:
            logger.error("SIDRA health_check falhou: %s", exc)
            return False

    # -- Construção de URL ---------------------------------------------------

    def _build_sidra_url(
        self,
        tabela: str,
        nivel: str,
        localidade: str,
        variavel: str,
        periodo: str,
        classificacao: str | None = None,
    ) -> str:
        """
        Monta a URL completa de consulta ao SIDRA conforme especificação oficial.

        Estrutura da URL:
            /values/t/{tabela}/{nivel}/{localidade}/v/{variavel}/p/{periodo}
            [/{classificacao}]

        Os parâmetros /d/ (decimais) e /h/ (cabeçalho) são omitidos
        intencionalmente: o SIDRA exige número inteiro em /d/ e "y"/"n" em /h/.
        Omitir usa os padrões da API (cabeçalho incluso, decimais da variável).

        Args:
            tabela       : código numérico da tabela SIDRA (ex: "1612").
            nivel        : nível territorial com prefixo n (ex: "n1", "n3").
            localidade   : código da localidade ou "all" para todas.
            variavel     : código da variável, "all" ou "allxp" (sem percentual).
            periodo      : período ou "last" para o mais recente.
            classificacao: segmento extra de classificação opcional.

        Returns:
            str: URL completa pronta para requisição.
        """
        path = f"/values/t/{tabela}/{nivel}/{localidade}/v/{variavel}/p/{periodo}"

        if classificacao:
            path += f"/{classificacao}"

        url = f"{self.base_url}{path}"
        logger.debug("SIDRA URL construída: %s", url)
        return url

    # -- Paginação por UF (limite de 50.000 valores por requisição) ---------

    # Códigos das 27 UFs — usados para paginar consultas em nível n6 (município)
    # que excedem o limite de 50.000 valores por requisição do SIDRA (ver
    # get_tabela(): tabelas com muitas categorias de classificação, consultadas
    # para todos os ~5.570 municípios de uma vez, estouram esse limite).
    UF_CODES: tuple[str, ...] = (
        "11", "12", "13", "14", "15", "16", "17", "21", "22", "23", "24", "25",
        "26", "27", "28", "29", "31", "32", "33", "35", "41", "42", "43", "50",
        "51", "52", "53",
    )

    _LIMIT_ERROR_MARKER = "excedeu o limite"

    # -- Consulta principal --------------------------------------------------

    def get_tabela(
        self,
        tabela: str,
        nivel: str = "n1",
        localidade: str = "all",
        variavel: str = "allxp",
        periodo: str = "last",
        classificacao: str | None = None,
    ) -> list[dict[str, Any]]:
        """
        Consulta genérica a uma tabela do SIDRA.

        Parâmetros principais:
            tabela      : código da tabela (ex: "1612" = Censo Pop. Residente).
            nivel       : nível territorial. Use SIDRAClient.NIVEIS para referência
                          ou informe diretamente "n1", "n3", "n6", etc.
            localidade  : código IBGE da localidade ou "all" para todas.
            variavel    : código da variável ou "allxp" para todas sem percentual.
            periodo     : código do período ou "last" para o mais recente.
            classificacao: filtro de classificação (opcional).

        Returns:
            list[dict]: lista de registros retornados pela API. O primeiro item
                        geralmente é o cabeçalho das colunas.

        Raises:
            APIHTTPError       : resposta com status de erro (exceto o limite de
                                 50.000 valores em nível n6/all, que é tratado
                                 automaticamente paginando por UF).
            APITimeoutError    : timeout excedido.
            APIConnectionError : falha de rede.

        Exemplos:
            # População total do Brasil — último censo
            client.get_tabela("1612", nivel="n1")

            # PIB municipal para todos os municípios do último período
            client.get_tabela("5938", nivel="n6", variavel="37", periodo="last")
        """
        try:
            return self._get_tabela_once(tabela, nivel, localidade, variavel, periodo, classificacao)
        except APIHTTPError as exc:
            # SIDRA limita requisições a 50.000 valores. Tabelas com muitas
            # categorias de classificação, no nível município (n6) para todo o
            # Brasil (localidade="all"), podem ultrapassar esse limite — nesse
            # caso específico, refaz a consulta paginando por UF (27
            # requisições menores) em vez de propagar o erro.
            if nivel == "n6" and localidade == "all" and exc.status_code == 400 \
                    and self._LIMIT_ERROR_MARKER in str(exc):
                logger.warning(
                    "SIDRAClient: tabela=%s excedeu o limite de valores do SIDRA em "
                    "nível nacional — paginando por UF (%d requisições)...",
                    tabela, len(self.UF_CODES),
                )
                return self._get_tabela_por_uf(tabela, variavel, periodo, classificacao)
            raise

    def _get_tabela_once(
        self,
        tabela: str,
        nivel: str,
        localidade: str,
        variavel: str,
        periodo: str,
        classificacao: str | None,
    ) -> list[dict[str, Any]]:
        """Executa uma única requisição ao SIDRA (sem paginação)."""
        url = self._build_sidra_url(
            tabela=tabela,
            nivel=nivel,
            localidade=localidade,
            variavel=variavel,
            periodo=periodo,
            classificacao=classificacao,
        )

        logger.info(
            "SIDRAClient: consultando tabela=%s | nivel=%s | localidade=%s | periodo=%s",
            tabela, nivel, localidade, periodo,
        )

        data: list[dict[str, Any]] = self._get(full_url=url, endpoint="")

        # O SIDRA retorna o cabeçalho como primeiro item da lista
        registros = len(data) - 1 if len(data) > 1 else 0
        logger.info(
            "SIDRAClient: tabela=%s retornou %d registro(s).", tabela, registros
        )

        return data

    def _get_tabela_por_uf(
        self,
        tabela: str,
        variavel: str,
        periodo: str,
        classificacao: str | None,
    ) -> list[dict[str, Any]]:
        """
        Consulta uma tabela em nível município (n6), uma UF por vez, usando a
        sintaxe SIDRA `in n3 {codigo}` para restringir a consulta aos
        municípios daquela UF. Concatena os resultados, mantendo apenas o
        cabeçalho (primeiro item) da primeira UF consultada.
        """
        combined: list[dict[str, Any]] = []
        for uf in self.UF_CODES:
            data = self._get_tabela_once(
                tabela=tabela,
                nivel="n6",
                localidade=f"in n3 {uf}",
                variavel=variavel,
                periodo=periodo,
                classificacao=classificacao,
            )
            if not data:
                continue
            if not combined:
                combined.append(data[0])  # cabeçalho
            combined.extend(data[1:])

        registros = len(combined) - 1 if len(combined) > 1 else 0
        logger.info(
            "SIDRAClient: tabela=%s (paginado por UF) retornou %d registro(s) no total.",
            tabela, registros,
        )
        return combined


# ---------------------------------------------------------------------------
# Arboviroses Client
# ---------------------------------------------------------------------------

class ArbovirosesClient(BaseAPIClient):
    """
    Cliente para os arquivos ZIP/JSON de arboviroses (SINAN) publicados pelo
    Ministério da Saúde no bucket S3 público `ckan.saude.gov.br`.

    Dengue, chikungunya e zika são distribuídos como um ZIP por ano, no padrão
    `{PREFIXO}BR{AA}.json.zip`, cada um contendo um único arquivo JSON com os
    registros brutos do SINAN.

    URL: /SINAN/{pasta}/json/{prefixo}{AA}.json.zip
    """

    SINAN_DISEASES: dict[str, tuple[str, str]] = {
        # doenca: (pasta no S3, prefixo do arquivo)
        "dengue": ("Dengue", "DENGBR"),
        "chikungunya": ("Chikungunya", "CHIKBR"),
        "zika": ("Zikavirus", "ZIKABR"),
    }

    YEARS: range = range(2016, 2027)  # 2016..2026 inclusive

    def __init__(self) -> None:
        super().__init__(ARBOVIROSES_S3_BASE_URL)

    # -- Health Check --------------------------------------------------------

    def health_check(self) -> bool:
        """
        Verifica disponibilidade do bucket S3 com um HEAD no ZIP de dengue de
        2016 — o ano mais antigo, publicado e estável entre as três doenças.
        """
        url = self.build_url("dengue", self.YEARS.start)
        try:
            response = self._session.get(url, timeout=REQUEST_TIMEOUT, stream=True)
            response.close()
            ok = response.status_code == 200
            logger.info("Arboviroses (S3) health_check → %s", "OK" if ok else "FALHA")
            return ok
        except requests.exceptions.RequestException as exc:
            logger.error("Arboviroses (S3) health_check falhou: %s", exc)
            return False

    # -- Construção de URL ---------------------------------------------------

    @classmethod
    def build_url(cls, doenca: str, ano: int) -> str:
        """
        Monta a URL do ZIP de uma doença/ano.

        Args:
            doenca: chave da doença ("dengue", "chikungunya" ou "zika").
            ano   : ano da base (ex: 2020).

        Returns:
            str: URL completa do ZIP no S3.

        Raises:
            KeyError: doença não suportada.
        """
        folder, prefix = cls.SINAN_DISEASES[doenca]
        return f"{ARBOVIROSES_S3_BASE_URL}/SINAN/{folder}/json/{prefix}{ano % 100:02d}.json.zip"

    # -- Consulta principal ---------------------------------------------------

    def get_casos(self, doenca: str, ano: int) -> list[dict[str, Any]]:
        """
        Baixa o ZIP de uma doença/ano, extrai o único membro e retorna os
        registros JSON brutos.

        Args:
            doenca: chave da doença ("dengue", "chikungunya" ou "zika").
            ano   : ano da base (ex: 2020).

        Returns:
            list[dict]: registros brutos do SINAN, sem qualquer transformação.

        Raises:
            APIHTTPError       : ZIP inexistente ou inacessível (ex: ano ainda
                                 não publicado — 403/404).
            APITimeoutError    : timeout atingido.
            APIConnectionError : falha de rede.
            zipfile.BadZipFile : ZIP corrompido.
        """
        url = self.build_url(doenca, ano)
        logger.info("ArbovirosesClient: baixando %s...", url)

        raw_bytes = self._get_bytes(url, timeout=ARBOVIROSES_REQUEST_TIMEOUT)

        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
            member = zf.namelist()[0]
            with zf.open(member) as fh:
                data: list[dict[str, Any]] = json.load(fh)

        logger.info(
            "ArbovirosesClient: %s/%d retornou %d registro(s).", doenca, ano, len(data)
        )
        return data

    def iter_casos(
        self, doenca: str, ano: int, batch_size: int = 50_000,
    ) -> Iterator[list[dict[str, Any]]]:
        """
        Como get_casos(), mas em lotes — usado por ArbovirosesIngestor para os
        anos de maior volume (dengue 2016/2019/2024 chegam a milhões de casos;
        get_casos() materializaria a lista inteira + um DataFrame único na
        memória, o que já foi medido em ~6-7GB de RSS só para dengue/2020,
        bem menor que esses anos).

        O ZIP em si ainda é baixado inteiro (`_get_bytes`) — não há forma
        simples de fazer streaming de HTTP + ZIP + JSON juntos, e o ganho não
        compensaria a complexidade: o ZIP comprimido é uma fração do JSON
        inflado, então baixá-lo inteiro não é o gargalo de memória. O gargalo
        é decodificar o array JSON inteiro numa lista Python de uma vez
        (`json.load`) — é isso que `ijson.items()` evita, iterando os
        registros um a um a partir do arquivo dentro do ZIP sem nunca montar
        a lista completa.

        Args:
            doenca     : chave da doença ("dengue", "chikungunya" ou "zika").
            ano        : ano da base (ex: 2020).
            batch_size : número de registros por lote cedido (yield). O
                         último lote pode ser menor.

        Yields:
            list[dict]: um lote de registros brutos do SINAN por vez.

        Raises:
            APIHTTPError       : ZIP inexistente ou inacessível.
            APITimeoutError    : timeout atingido.
            APIConnectionError : falha de rede.
            zipfile.BadZipFile : ZIP corrompido.
        """
        url = self.build_url(doenca, ano)
        logger.info("ArbovirosesClient: baixando %s (modo streaming)...", url)

        raw_bytes = self._get_bytes(url, timeout=ARBOVIROSES_REQUEST_TIMEOUT)

        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
            member = zf.namelist()[0]
            with zf.open(member) as fh:
                batch: list[dict[str, Any]] = []
                total = 0
                for record in ijson.items(fh, "item"):
                    batch.append(record)
                    if len(batch) >= batch_size:
                        total += len(batch)
                        yield batch
                        batch = []
                if batch:
                    total += len(batch)
                    yield batch

        logger.info(
            "ArbovirosesClient: %s/%d retornou %d registro(s) (streaming).",
            doenca, ano, total,
        )
