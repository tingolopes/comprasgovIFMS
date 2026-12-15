"""
pipeline/transformer_contratos.py
-----------------------------------
Varre temp/contratos/ (API principal) e temp/contratos_dadosabertos/
(fallback) e gera contratos.csv para Power BI.

Cada linha representa um contrato único.

API principal (contratos.gov.br): deduplicação por id_contrato — mantém o
registro com data_extracao mais recente.

Dados abertos (fallback): não traz o id do Contratos.gov.br. Cada registro
é casado com um contrato já conhecido pela chave
(UG, número do contrato, CPF/CNPJ do fornecedor) — ou (UG, número) quando
isso é unívoco — e, se a extração for mais recente, atualiza os campos
desse contrato preservando o id_contrato (vínculo com os responsáveis).
Contratos que só existem nos dados abertos entram com um id_contrato
sintético NEGATIVO (determinístico), apenas se a extração de dados
abertos for mais recente que a última extração da API principal daquela UG.

Uso como módulo:
    from pipeline.transformer_contratos import transformar
    transformar()

Uso via CLI:
    python -m pipeline.transformer_contratos
"""

import csv
import glob
import hashlib
import json
import os
import re
import sys
from datetime import datetime
from typing import Optional

from config.config import EXPORT_CONFIG, CONFIG_CONTRATOS

_PASTA_CONTRATOS = CONFIG_CONTRATOS["pasta_cache"]
_PASTA_DA        = CONFIG_CONTRATOS["pasta_cache_dadosabertos"]
_SIGLA_POR_UG    = {u["codigo"]: u["sigla"] for u in CONFIG_CONTRATOS["uasgs"]}

FONTE_PRINCIPAL = "contratos.gov.br"
FONTE_DA        = "dadosabertos"

# ---------------------------------------------------------------------------
# Schema do CSV final
# ---------------------------------------------------------------------------
COLUNAS = [
    # Rastreabilidade
    "arquivo_origem",
    "data_extracao",

    # Identificação
    "id_contrato",
    "id_compra",
    "numero",
    "processo",
    "origem_sigla",
    "origem_uasg",

    # Tipo e modalidade
    "tipo",
    "modalidade",
    "codigo_modalidade",
    "licitacao_numero",
    "unidade_compra",

    # Fornecedor
    "fornecedor_cnpj",
    "fornecedor_nome",

    # Valores
    "valor_global",
    "valor_parcela",

    # Vigência
    "vigencia_inicio",
    "vigencia_fim",
    "prorrogavel",

    # Links úteis
    "link_responsaveis",

    # Rastreabilidade da fonte (no fim para não deslocar colunas existentes)
    "fonte_dados",
]


# ---------------------------------------------------------------------------
# Utilitários
# ---------------------------------------------------------------------------

def _limpar(texto: Optional[str]) -> str:
    if not texto or str(texto).lower() in ("null", "none"):
        return ""
    t = str(texto)
    t = t.replace('"', '')
    t = t.replace('`', "'")
    t = t.replace('´', '')
    t = re.sub(r"\s+", " ", t).strip()
    return t


def _valor(v) -> str:
    if v is None:
        return ""
    try:
        return f"{float(v):.2f}".replace(".", ",")
    except (ValueError, TypeError):
        return str(v)


def _data(valor: Optional[str]) -> str:
    if not valor:
        return ""
    tentativas = [
        ("%Y-%m-%dT%H:%M:%S", 19),
        ("%Y-%m-%d %H:%M:%S", 19),
        ("%Y-%m-%d",          10),
        ("%d/%m/%Y",          10),
    ]
    for fmt, tam in tentativas:
        try:
            return datetime.strptime(str(valor)[:tam], fmt).strftime("%d/%m/%Y")
        except (ValueError, TypeError):
            continue
    return str(valor)


def _bool_str(v) -> str:
    if v is None:
        return ""
    if isinstance(v, bool):
        return "Sim" if v else "Não"
    s = str(v).lower()
    if s in ("true", "1", "sim"):
        return "Sim"
    if s in ("false", "0", "não", "nao"):
        return "Não"
    return str(v)


def _parse_fornecedor(c: dict) -> tuple[str, str]:
    """
    Extrai (cnpj, nome) do objeto fornecedor.
    A API retorna fornecedor como objeto aninhado: {"cnpj": "...", "nome": "..."}
    """
    forn = c.get("fornecedor", {}) or {}
    if isinstance(forn, dict):
        return str(forn.get("cnpj_cpf_idgener") or "").strip(), _limpar(forn.get("nome"))
    return "", ""


# ---------------------------------------------------------------------------
# Indexação — deduplicação por id_contrato
# ---------------------------------------------------------------------------

def _indexar() -> dict[str, dict]:
    """
    Retorna { id_contrato: registro } — deduplicado pelo mais recente.
    """
    banco: dict[str, dict] = {}

    jsons = sorted(glob.glob(f"{_PASTA_CONTRATOS}/contratos_*.json"))
    if not jsons:
        print(f"⚠️  Nenhum JSON em {_PASTA_CONTRATOS}")
        return banco

    print(f"📂 {len(jsons)} arquivo(s) de contratos encontrado(s). Processando...")

    for caminho in jsons:
        try:
            with open(caminho, encoding="utf-8") as f:
                envelope = json.load(f)
        except Exception as exc:
            print(f"  ⚠️  Erro ao ler {caminho}: {exc}")
            continue

        if envelope.get("metadata", {}).get("status") != "SUCESSO":
            continue

        arquivo = os.path.basename(caminho)
        data_ext = envelope.get("metadata", {}).get("data_extracao", "")

        for reg in envelope.get("respostas", {}).get("resultado", []) or []:
            if not isinstance(reg, dict):
                continue

            id_c = str(reg.get("id") or "")
            if not id_c:
                continue

            reg["_arquivo_origem"] = arquivo
            reg["_data_extracao"] = data_ext

            if id_c not in banco or data_ext > banco[id_c].get("_data_extracao", ""):
                banco[id_c] = reg

    return banco


# ---------------------------------------------------------------------------
# Mapeamento de campos
# ---------------------------------------------------------------------------

def _mapear(reg: dict) -> dict:
    cnpj, nome_forn = _parse_fornecedor(reg)
    id_c = str(reg.get("id") or "")

    # --- GERAÇÃO DO ID_COMPRA (Blindado contra None) ---
    unidade_compra = str(reg.get("unidade_compra") or "")
    codigo_modalidade = str(reg.get("codigo_modalidade") or "")
    numero_compra = str(reg.get("licitacao_numero") or "").replace("/", "")

    # Só gera o ID se houver licitação e NÃO for NAOSEAPLIC, caso contrário deixa vazio
    id_compra = f"{unidade_compra}{codigo_modalidade}{numero_compra}" if numero_compra and codigo_modalidade != "NAOSEAPLIC" else ""

    return {
        "arquivo_origem":     reg.get("_arquivo_origem", ""),
        "data_extracao":      reg.get("_data_extracao", ""),
        "id_contrato":        id_c,
        "id_compra":          id_compra,
        "numero":             reg.get("numero_contrato") or reg.get("numero", ""),
        "processo":           reg.get("processo", ""),
        "origem_sigla":       reg.get("origem_sigla", ""),
        "origem_uasg":        reg.get("origem_uasg", ""),
        "tipo":               reg.get("tipo", ""),
        "modalidade":         reg.get("modalidade", ""),
        "unidade_compra":     unidade_compra,
        "codigo_modalidade":  codigo_modalidade,
        "licitacao_numero":   reg.get("licitacao_numero", ""),
        "fornecedor_cnpj":    cnpj,
        "fornecedor_nome":    nome_forn,
        "valor_global":       _valor(reg.get("valor_global")),
        "valor_parcela":      _valor(reg.get("valor_parcela")),
        "vigencia_inicio":    _data(reg.get("vigencia_inicio")),
        "vigencia_fim":       _data(reg.get("vigencia_fim")),
        "prorrogavel":        _bool_str(reg.get("prorrogavel")),
        "link_responsaveis": (
            f"https://contratos.comprasnet.gov.br/gescon/contrato/{id_c}/responsaveis"
            if id_c else ""
        ),
    }


# ---------------------------------------------------------------------------
# Dados abertos (fallback)
# ---------------------------------------------------------------------------

def _digitos(s) -> str:
    return re.sub(r"\D", "", str(s or ""))


def _numero_norm(n) -> str:
    return str(n or "").upper().replace("/", "").strip()


def _formatar_ni(ni) -> str:
    """Formata CPF/CNPJ como na API principal (000.000.000-00 / 00.000.000/0000-00)."""
    d = _digitos(ni)
    if len(d) == 14:
        return f"{d[:2]}.{d[2:5]}.{d[5:8]}/{d[8:12]}-{d[12:]}"
    if len(d) == 11:
        return f"{d[:3]}.{d[3:6]}.{d[6:9]}-{d[9:]}"
    return str(ni or "").strip()


def _chave_principal(reg: dict) -> tuple[str, str, str]:
    forn = reg.get("fornecedor") or {}
    return (
        str(reg.get("origem_uasg") or ""),
        _numero_norm(reg.get("numero")),
        _digitos(forn.get("cnpj_cpf_idgener") if isinstance(forn, dict) else ""),
    )


def _chave_da(reg: dict) -> tuple[str, str, str]:
    return (
        str(reg.get("codigoUnidadeGestora") or ""),
        _numero_norm(reg.get("numeroContrato")),
        _digitos(reg.get("niFornecedor")),
    )


def _id_sintetico(chave: tuple) -> str:
    """Id negativo e determinístico para contratos sem id do Contratos.gov.br."""
    h = hashlib.sha1("|".join(chave).encode("utf-8")).hexdigest()
    return str(-(int(h[:13], 16) % 10**15 or 1))


def _indexar_da() -> list[dict]:
    """
    Lê temp/contratos_dadosabertos/contratos_da_*.json.
    Descarta contratos excluídos e deduplica pela chave, mantendo a
    inclusão mais recente.
    """
    jsons = sorted(glob.glob(f"{_PASTA_DA}/contratos_da_*.json"))
    if not jsons:
        return []

    print(f"📂 {len(jsons)} arquivo(s) de dados abertos encontrado(s). Processando...")
    banco: dict[tuple, dict] = {}

    for caminho in jsons:
        try:
            with open(caminho, encoding="utf-8") as f:
                envelope = json.load(f)
        except Exception as exc:
            print(f"  ⚠️  Erro ao ler {caminho}: {exc}")
            continue

        if envelope.get("metadata", {}).get("status") != "SUCESSO":
            continue

        arquivo  = os.path.basename(caminho)
        data_ext = envelope.get("metadata", {}).get("data_extracao", "")

        for reg in envelope.get("respostas", {}).get("resultado", []) or []:
            if not isinstance(reg, dict) or reg.get("contratoExcluido"):
                continue
            chave = _chave_da(reg)
            if not chave[0] or not chave[1]:
                continue

            reg["_arquivo_origem"] = arquivo
            reg["_data_extracao"]  = data_ext

            atual = banco.get(chave)
            if atual is None or (
                (reg.get("dataHoraInclusao") or ""), data_ext
            ) > (
                (atual.get("dataHoraInclusao") or ""), atual["_data_extracao"]
            ):
                banco[chave] = reg

    return list(banco.values())


def _mapear_da(reg: dict, id_c: str) -> dict:
    """Converte um registro dos dados abertos para o schema do CSV."""
    ug = str(reg.get("codigoUnidadeGestora") or "")
    return {
        "arquivo_origem":    reg.get("_arquivo_origem", ""),
        "data_extracao":     reg.get("_data_extracao", ""),
        "id_contrato":       id_c,
        "id_compra":         str(reg.get("idCompra") or ""),
        "numero":            reg.get("numeroContrato") or "",
        "processo":          reg.get("processo") or "",
        "origem_sigla":      _SIGLA_POR_UG.get(ug, ""),
        "origem_uasg":       ug,
        "tipo":              reg.get("nomeTipo") or "",
        "modalidade":        reg.get("nomeModalidadeCompra") or "",
        "codigo_modalidade": reg.get("codigoModalidadeCompra") or "",
        "licitacao_numero":  reg.get("numeroCompra") or "",
        "unidade_compra":    str(reg.get("codigoUnidadeRealizadoraCompra") or ""),
        "fornecedor_cnpj":   _formatar_ni(reg.get("niFornecedor")),
        "fornecedor_nome":   _limpar(reg.get("nomeRazaoSocialFornecedor")),
        "valor_global":      _valor(reg.get("valorGlobal")),
        "valor_parcela":     _valor(reg.get("valorParcela")),
        "vigencia_inicio":   _data(reg.get("dataVigenciaInicial")),
        "vigencia_fim":      _data(reg.get("dataVigenciaFinal")),
        "prorrogavel":       "",   # não disponível nos dados abertos
        "link_responsaveis": "",   # sem id do Contratos.gov.br
        "fonte_dados":       FONTE_DA,
    }


# Campos que identificam o contrato no Contratos.gov.br — nunca sobrescritos
_CAMPOS_PRESERVADOS = {"id_contrato", "link_responsaveis", "origem_sigla",
                       "origem_uasg", "fonte_dados"}


def _mesclar(linha: dict, linha_da: dict) -> None:
    """Atualiza `linha` (API principal) com valores não vazios dos dados abertos."""
    for campo, valor in linha_da.items():
        if campo in _CAMPOS_PRESERVADOS or valor in ("", None):
            continue
        linha[campo] = valor
    linha["fonte_dados"] = f"{FONTE_PRINCIPAL}+{FONTE_DA}"


def _aplicar_dadosabertos(banco: dict[str, dict], linhas: dict[str, dict]) -> dict[str, int]:
    """
    Incorpora os registros dos dados abertos em `linhas` (in-place).
    Retorna estatísticas.
    """
    stats = {"lidos": 0, "casados": 0, "atualizados": 0, "novos": 0, "ignorados": 0}
    registros_da = _indexar_da()
    if not registros_da:
        return stats
    stats["lidos"] = len(registros_da)

    # Índices da API principal
    idx_completo: dict[tuple, str] = {}
    idx_parcial: dict[tuple, set] = {}
    ultima_extracao_ug: dict[str, str] = {}
    for id_c, reg in banco.items():
        chave = _chave_principal(reg)
        # Em caso de chave repetida, fica o maior id (cadastro mais recente)
        if chave not in idx_completo or int(id_c) > int(idx_completo[chave]):
            idx_completo[chave] = id_c
        idx_parcial.setdefault(chave[:2], set()).add(id_c)
        ug = chave[0]
        ultima_extracao_ug[ug] = max(ultima_extracao_ug.get(ug, ""), reg.get("_data_extracao", ""))

    for reg in registros_da:
        chave = _chave_da(reg)
        id_c = idx_completo.get(chave)
        if id_c is None and not chave[2]:
            # Só usa chave parcial (UG, número) quando o fornecedor veio vazio
            candidatos = idx_parcial.get(chave[:2], set())
            if len(candidatos) == 1:
                id_c = next(iter(candidatos))

        if id_c is not None:
            stats["casados"] += 1
            if reg["_data_extracao"] > banco[id_c].get("_data_extracao", ""):
                _mesclar(linhas[id_c], _mapear_da(reg, id_c))
                stats["atualizados"] += 1
            continue

        # Contrato desconhecido pela API principal
        if reg["_data_extracao"] > ultima_extracao_ug.get(chave[0], ""):
            id_s = _id_sintetico(chave)
            linhas[id_s] = _mapear_da(reg, id_s)
            stats["novos"] += 1
        else:
            stats["ignorados"] += 1

    return stats


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def transformar(
    pasta_contratos: str = _PASTA_CONTRATOS,
    caminho_saida: Optional[str] = None,
) -> None:
    global _PASTA_CONTRATOS
    _PASTA_CONTRATOS = pasta_contratos

    if caminho_saida is None:
        caminho_saida = os.path.join(
            EXPORT_CONFIG["pasta_saida"], "contratos.csv")

    banco = _indexar()
    linhas = {id_c: {**_mapear(reg), "fonte_dados": FONTE_PRINCIPAL}
              for id_c, reg in banco.items()}

    stats_da = _aplicar_dadosabertos(banco, linhas)

    if not linhas:
        print("⚠️  Nenhum contrato válido encontrado.")
        return

    registros = list(linhas.values())
    registros.sort(key=lambda r: (
        r.get("origem_sigla") or "", r.get("numero") or ""))

    os.makedirs(os.path.dirname(caminho_saida) or ".", exist_ok=True)

    with open(caminho_saida, "w", newline="",
              encoding=EXPORT_CONFIG["encoding"]) as f:
        writer = csv.DictWriter(
            f, fieldnames=COLUNAS,
            delimiter=EXPORT_CONFIG["separador"],
            extrasaction="ignore",
        )
        writer.writeheader()
        writer.writerows(registros)

    prorrogaveis = sum(1 for r in registros if r["prorrogavel"] == "Sim")

    print(f"\n✅ CSV gerado: {caminho_saida}")
    print(f"   Contratos    : {len(registros)}")
    print(f"   Prorrogáveis : {prorrogaveis}")
    print(f"   Colunas      : {len(COLUNAS)}")
    if stats_da["lidos"]:
        print(f"   Dados abertos: {stats_da['lidos']} lidos | {stats_da['casados']} casados "
              f"({stats_da['atualizados']} atualizados) | {stats_da['novos']} novos "
              f"| {stats_da['ignorados']} ignorados (API principal mais recente)")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(
        description="Transforma JSONs de contratos em contratos.csv para Power BI."
    )
    parser.add_argument("--pasta", default=_PASTA_CONTRATOS)
    parser.add_argument("--saida", default=os.path.join(
        EXPORT_CONFIG["pasta_saida"], "contratos.csv"))
    args = parser.parse_args()
    transformar(pasta_contratos=args.pasta, caminho_saida=args.saida)
