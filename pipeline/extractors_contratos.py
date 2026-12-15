"""
pipeline/extractors_contratos.py
----------------------------------
Extrai a lista de contratos das UASGs do IFMS.

Fonte principal — contratos.comprasnet.gov.br/api/contrato/ug/{codigo}
    Uma consulta por UASG, lista direta sem paginação.
    Traz o `id` do Contratos.gov.br, usado para buscar os responsáveis.

Fallback — dadosabertos.compras.gov.br/modulo-contratos/1_consultarContratos
    Acionado quando alguma UASG não pôde ser obtida pela fonte principal.
    Filtro de vigência limitado a 365 dias → uma consulta (paginada) por
    ano de vigência inicial, para o órgão inteiro. Não traz o `id` do
    Contratos.gov.br; o casamento com os contratos já conhecidos é feito
    no transformer_contratos.

Disjuntor (circuit breaker)
    Após `limite_falhas_consecutivas_contratos` falhas seguidas, a fonte
    principal é abandonada: as UASGs restantes não são consultadas e o
    estado é gravado em `arquivo_estado_api`. Nas execuções seguintes a
    fonte principal é ignorada até terminar a pausa
    (`horas_pausa_api_contratos`); depois disso volta a ser testada.

Cache com validade de DIAS_VALIDADE_CACHE_CONTRATOS dias. Falha nunca
sobrescreve cache SUCESSO.

Nomenclatura dos arquivos:
    temp/contratos/contratos_{sigla}.json              (fonte principal)
    temp/contratos_dadosabertos/contratos_da_{ano}.json (fallback)

Uso como módulo:
    from pipeline.extractors_contratos import executar
    falhas = executar()

Uso via CLI:
    python -m pipeline.extractors_contratos
"""

import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from urllib.parse import urlencode

import requests

from config.config import CONFIG_CONTRATOS, HTTP_HEADERS, PIPELINE_CONFIG

# ---------------------------------------------------------------------------
# Configuração local
# ---------------------------------------------------------------------------
_BASE_URL  = CONFIG_CONTRATOS["base_url"]
_PASTA     = CONFIG_CONTRATOS["pasta_cache"]
_UASGS     = CONFIG_CONTRATOS["uasgs"]

_DA_URL    = CONFIG_CONTRATOS["base_url_dadosabertos"] + CONFIG_CONTRATOS["path_dadosabertos"]
_DA_PASTA  = CONFIG_CONTRATOS["pasta_cache_dadosabertos"]
_DA_ORGAO  = CONFIG_CONTRATOS["codigo_orgao"]
_DA_ANOS   = CONFIG_CONTRATOS["anos_dadosabertos"]
_ARQ_ESTADO = CONFIG_CONTRATOS["arquivo_estado_api"]

_DIAS_VALIDADE      = PIPELINE_CONFIG.get("dias_validade_cache_contratos", 1)
_LOG_INTERVALO_SKIP = PIPELINE_CONFIG.get("log_intervalo_skip", 50)
_LIMITE_FALHAS      = PIPELINE_CONFIG.get("limite_falhas_consecutivas_contratos", 3)
_HORAS_PAUSA        = PIPELINE_CONFIG.get("horas_pausa_api_contratos", 24)
_TAMANHO_PAGINA     = PIPELINE_CONFIG.get("tamanho_pagina", 500)

_FMT_DATA = "%Y-%m-%d %H:%M:%S"


# ---------------------------------------------------------------------------
# Cache
# ---------------------------------------------------------------------------

def _carregar_json(caminho: str) -> dict:
    if not os.path.exists(caminho):
        return {}
    try:
        with open(caminho, "r", encoding="utf-8") as f:
            return json.load(f) or {}
    except Exception as exc:
        print(f"⚠️  Erro ao ler {caminho}: {exc}")
        return {}


def _e_sucesso(caminho: str) -> bool:
    """Retorna True se o arquivo existe e tem status SUCESSO — ignora validade."""
    return _carregar_json(caminho).get("metadata", {}).get("status") == "SUCESSO"


def _verificar_cache(caminho: str) -> tuple[bool, dict]:
    """
    Retorna (valido, dados).
    Inválido se: não existe, não é SUCESSO, ou mais velho que DIAS_VALIDADE.
    """
    dados = _carregar_json(caminho)
    if dados.get("metadata", {}).get("status") != "SUCESSO":
        return False, dados

    data_str = dados.get("metadata", {}).get("data_extracao", "")
    try:
        data_ext = datetime.strptime(data_str, _FMT_DATA)
        if (datetime.now() - data_ext).days >= _DIAS_VALIDADE:
            return False, dados
    except ValueError:
        return False, dados

    return True, dados


def _salvar(caminho: str, url: str, conteudo, status: str = "SUCESSO",
            fonte: str = "contratos.gov.br") -> None:
    """Nunca sobrescreve cache SUCESSO com falha."""
    if status != "SUCESSO" and _e_sucesso(caminho):
        return

    envelope = {
        "metadata": {
            "url_consultada": url,
            "data_extracao":  datetime.now().strftime(_FMT_DATA),
            "status":         status,
            "fonte":          fonte,
        },
        "respostas": {"resultado": conteudo if conteudo is not None else []},
    }
    with open(caminho, "w", encoding="utf-8") as f:
        json.dump(envelope, f, ensure_ascii=False, indent=4)


# ---------------------------------------------------------------------------
# Disjuntor da API principal
# ---------------------------------------------------------------------------

class _Disjuntor:
    """
    Conta falhas consecutivas da API principal (thread-safe).
    Abre ao atingir o limite; o estado aberto é persistido em disco
    para que as próximas execuções pulem a API até o fim da pausa.
    """

    def __init__(self, limite: int, horas_pausa: float, arquivo: str):
        self._lock = threading.Lock()
        self._limite = limite
        self._horas_pausa = horas_pausa
        self._arquivo = arquivo
        self.falhas_seguidas = 0
        self.aberto = False
        self.motivo = ""
        self.pausada_ate: datetime | None = None
        self._carregar()

    # -- persistência -------------------------------------------------------
    def _carregar(self) -> None:
        estado = _carregar_json(self._arquivo)
        ate = estado.get("api_principal_pausada_ate")
        if not ate:
            return
        try:
            ate_dt = datetime.strptime(ate, _FMT_DATA)
        except ValueError:
            return
        if ate_dt > datetime.now():
            self.aberto = True
            self.pausada_ate = ate_dt
            self.motivo = estado.get("motivo", "")

    def _gravar(self) -> None:
        os.makedirs(os.path.dirname(self._arquivo) or ".", exist_ok=True)
        estado = {
            "api_principal_pausada_ate": (
                self.pausada_ate.strftime(_FMT_DATA) if self.pausada_ate else None),
            "motivo":       self.motivo,
            "atualizado_em": datetime.now().strftime(_FMT_DATA),
        }
        with open(self._arquivo, "w", encoding="utf-8") as f:
            json.dump(estado, f, ensure_ascii=False, indent=4)

    # -- operação -----------------------------------------------------------
    def registrar_sucesso(self) -> None:
        with self._lock:
            self.falhas_seguidas = 0
            if os.path.exists(self._arquivo) and not self.aberto:
                self.pausada_ate = None
                self.motivo = ""
                self._gravar()

    def registrar_falha(self, status: str) -> bool:
        """Registra falha. Retorna True se esta falha abriu o disjuntor."""
        with self._lock:
            if self.aberto:
                return False
            self.falhas_seguidas += 1
            if self.falhas_seguidas < self._limite:
                return False
            self.aberto = True
            self.pausada_ate = datetime.now() + timedelta(hours=self._horas_pausa)
            self.motivo = f"{self.falhas_seguidas} falhas consecutivas (último status: {status})"
            self._gravar()
            return True


# ---------------------------------------------------------------------------
# HTTP — API principal
# ---------------------------------------------------------------------------

def _get(url: str) -> tuple[list | None, str]:
    atraso     = PIPELINE_CONFIG["backoff_inicial"]
    tentativas = PIPELINE_CONFIG["backoff_tentativas"]
    timeout    = PIPELINE_CONFIG["timeout_segundos"]

    for tentativa in range(1, tentativas + 1):
        try:
            resp = requests.get(url, headers=HTTP_HEADERS, timeout=timeout)
            if resp.status_code == 200:
                dados = resp.json()
                # API pode retornar lista direta, {data: []}, ou {_embedded: {}}
                if isinstance(dados, list):
                    return dados, "SUCESSO"
                elif "data" in dados:
                    return dados["data"], "SUCESSO"
                elif "_embedded" in dados:
                    return dados["_embedded"].get("contratos", []), "SUCESSO"
                else:
                    return [dados], "SUCESSO"
            elif resp.status_code == 429:
                time.sleep(15 * tentativa)
                continue
            else:
                return None, f"ERRO_{resp.status_code}"
        except Exception as exc:
            print(f"⚠️  Tentativa {tentativa} ({url}): {exc}")
        time.sleep(atraso)
        atraso *= 2

    return None, "FALHA"


# ---------------------------------------------------------------------------
# HTTP — API de dados abertos (fallback)
# ---------------------------------------------------------------------------

def _get_da(params: dict) -> tuple[dict | None, str]:
    """GET na API de dados abertos com backoff. Retorna (json, status)."""
    atraso     = PIPELINE_CONFIG["backoff_inicial"]
    tentativas = PIPELINE_CONFIG["backoff_tentativas"]
    timeout    = PIPELINE_CONFIG["timeout_segundos"]

    for tentativa in range(1, tentativas + 1):
        try:
            resp = requests.get(_DA_URL, params=params,
                                headers=HTTP_HEADERS, timeout=timeout)
            if resp.status_code == 200:
                dados = resp.json()
                if isinstance(dados, dict) and "resultado" in dados:
                    return dados, "SUCESSO"
                print(f"⚠️  Resposta inesperada da API de dados abertos: {str(dados)[:200]}")
            elif resp.status_code == 400:
                # Erro de parâmetro (ex.: período > 365 dias) — não adianta repetir
                print(f"⚠️  Dados abertos 400: {resp.text[:200]}")
                return None, "ERRO_400"
            elif resp.status_code in (429, 500, 502, 503, 504):
                espera = (15 if resp.status_code == 429 else 5) * tentativa
                print(f"⚠️  Dados abertos {resp.status_code}. Aguardando {espera}s "
                      f"(tentativa {tentativa}/{tentativas})...")
                time.sleep(espera)
                continue
            else:
                return None, f"ERRO_{resp.status_code}"
        except Exception as exc:
            print(f"⚠️  Tentativa {tentativa} (dados abertos): {exc}")
        time.sleep(atraso)
        atraso *= 2

    return None, "FALHA"


# ---------------------------------------------------------------------------
# Tarefas individuais
# ---------------------------------------------------------------------------

def _processar(uasg: dict, disjuntor: _Disjuntor) -> tuple[str, str]:
    """
    Consulta uma UASG na API principal.
    Retorna (situacao, mensagem) — situacao ∈ {SKIP, DONE, FALHA, PULADO}.
    """
    sigla  = uasg["sigla"]
    codigo = uasg["codigo"]
    nome   = os.path.join(_PASTA, f"contratos_{sigla}.json")

    valido, _ = _verificar_cache(nome)
    if valido:
        return "SKIP", f"⏭️ SKIP | {sigla}"

    if disjuntor.aberto:
        return "PULADO", f"⛔ PULADO | {sigla} | API principal desligada"

    url = f"{_BASE_URL}/contrato/ug/{codigo}"
    dados, status = _get(url)

    if status == "SUCESSO" and dados is not None:
        # Enriquece cada contrato com a sigla de origem
        for c in dados:
            c["origem_sigla"] = sigla
            c["origem_uasg"]  = codigo
        disjuntor.registrar_sucesso()
    elif disjuntor.registrar_falha(status):
        print(f"🔌 API principal de contratos desligada após {_LIMITE_FALHAS} falhas "
              f"consecutivas. Usando apenas a API de dados abertos até "
              f"{disjuntor.pausada_ate:%d/%m/%Y %H:%M}.")

    _salvar(nome, url, dados, status)

    if status == "SUCESSO":
        return "DONE", f"✅ DONE | {sigla} | {len(dados or [])} contratos"
    return "FALHA", f"❌ {status} | {sigla}"


def _processar_ano_da(ano: int) -> tuple[str, str]:
    """
    Baixa (com paginação) todos os contratos do órgão com vigência
    inicial no ano informado, pela API de dados abertos.
    """
    nome = os.path.join(_DA_PASTA, f"contratos_da_{ano}.json")

    valido, _ = _verificar_cache(nome)
    if valido:
        return "SKIP", f"⏭️ SKIP | DA {ano}"

    params = {
        "tamanhoPagina":          _TAMANHO_PAGINA,
        "codigoOrgao":            _DA_ORGAO,
        "dataVigenciaInicialMin": f"{ano}-01-01",
        "dataVigenciaInicialMax": f"{ano}-12-31",
    }
    url_log = f"{_DA_URL}?{urlencode(params)}"

    registros: list = []
    pagina = 1
    while True:
        dados, status = _get_da({**params, "pagina": pagina})
        if status != "SUCESSO":
            _salvar(nome, url_log, None, status, fonte="dadosabertos")
            return "FALHA", f"❌ {status} | DA {ano} | página {pagina}"

        registros.extend(dados.get("resultado") or [])
        if not dados.get("paginasRestantes"):
            break
        pagina += 1

    _salvar(nome, url_log, registros, "SUCESSO", fonte="dadosabertos")
    return "DONE", f"✅ DONE | DA {ano} | {len(registros)} contratos"


# ---------------------------------------------------------------------------
# Execução em pool com log de progresso
# ---------------------------------------------------------------------------

def _executar_pool(funcao, itens: list, workers: int) -> dict[str, int]:
    """Executa `funcao(item)` em paralelo. Retorna contagem por situação."""
    total = len(itens)
    contagem = {"SKIP": 0, "DONE": 0, "FALHA": 0, "PULADO": 0}
    concluidas = ultimo_log_skip = 0

    with ThreadPoolExecutor(max_workers=workers) as pool:
        try:
            futures = {pool.submit(funcao, it): it for it in itens}
            for future in as_completed(futures):
                concluidas += 1
                situacao, msg = future.result()
                contagem[situacao] += 1

                perc = concluidas / total * 100
                ts   = datetime.now().strftime("%H:%M:%S")
                sufixo = f"{concluidas}/{total} ({perc:.1f}%) | Falhas: {contagem['FALHA']}"

                if situacao == "SKIP":
                    if (contagem["SKIP"] - ultimo_log_skip) >= _LOG_INTERVALO_SKIP:
                        ultimo_log_skip = contagem["SKIP"]
                        print(f"[{ts}] ⏭️  SKIPs: {contagem['SKIP']} | {sufixo}")
                else:
                    print(f"[{ts}] {msg} | {sufixo}")

        except KeyboardInterrupt:
            print("\n🛑 Interrompido pelo usuário.")
            pool.shutdown(wait=False, cancel_futures=True)
            sys.exit(0)

    return contagem


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def executar() -> int:
    """
    Extrai contratos de todas as UASGs, com fallback para a API de dados
    abertos. Retorna o número de falhas não cobertas pelo fallback.
    """
    os.makedirs(_PASTA, exist_ok=True)
    os.makedirs(_DA_PASTA, exist_ok=True)

    disjuntor = _Disjuntor(_LIMITE_FALHAS, _HORAS_PAUSA, _ARQ_ESTADO)
    workers   = PIPELINE_CONFIG.get("max_workers_contratos", 5)
    total     = len(_UASGS)

    print(f"   UASGs       : {total}")
    print(f"   Validade    : {_DIAS_VALIDADE} dia(s)")

    # -- 1) API principal ---------------------------------------------------
    if disjuntor.aberto:
        print(f"\n🔌 API principal de contratos desligada até "
              f"{disjuntor.pausada_ate:%d/%m/%Y %H:%M} ({disjuntor.motivo}).")
        print("   Consultando apenas a API de dados abertos "
              "(caches válidos da API principal continuam sendo usados).\n")
    else:
        print(f"\n🚀 INICIANDO EXTRAÇÃO DE CONTRATOS | WORKERS: {workers} | TOTAL: {total}\n")

    cont_principal = _executar_pool(
        lambda u: _processar(u, disjuntor), _UASGS, workers)

    nao_obtidas = cont_principal["FALHA"] + cont_principal["PULADO"]
    print(f"\n   API principal → DONE: {cont_principal['DONE']} | SKIP: {cont_principal['SKIP']} "
          f"| FALHA: {cont_principal['FALHA']} | PULADO: {cont_principal['PULADO']}")

    if nao_obtidas == 0:
        print(f"\n✅ FIM | Falhas: 0 | SKIPs: {cont_principal['SKIP']}")
        return 0

    # -- 2) Fallback: API de dados abertos ---------------------------------
    anos = list(_DA_ANOS)
    print(f"\n🛟 FALLBACK DADOS ABERTOS | {nao_obtidas} UASG(s) sem dados da API principal "
          f"| Anos: {anos[0]}–{anos[-1]} | Órgão: {_DA_ORGAO}\n")
    cont_da = _executar_pool(_processar_ano_da, anos, min(workers, 3))

    falhas = cont_da["FALHA"]
    print(f"\n✅ FIM | Fallback → DONE: {cont_da['DONE']} | SKIP: {cont_da['SKIP']} "
          f"| Falhas: {falhas}")
    if falhas:
        print(f"⚠️  {falhas} ano(s) não obtidos na API de dados abertos — "
              f"contratos dessas UASGs podem estar desatualizados.")
    return falhas


if __name__ == "__main__":
    sys.exit(0 if executar() == 0 else 1)
