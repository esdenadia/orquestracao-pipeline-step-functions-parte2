"""
Lambda: validar-entrada   (Python 3.12)

Primeiro passo da maquina de estados pipeline-mro-principal.

Entrada (montada pela Step Function a partir do evento "Object Created" do S3 via EventBridge):
    {"bucket": "mro-datalake-<conta>-us-east-2",
     "key":    "bronze/faturas/_SUCCESS"}            <- marcador de fim de lote

O que faz:
  1. Confere se o arquivo esta na zona Bronze e descobre a tabela (bronze/<tabela>/...).
  2. Evento de MARCADOR DE LOTE (_SUCCESS): escolhe um arquivo de dados da particao mais recente.
     -> a regra do EventBridge dispara so no marcador: 1 execucao por lote, nao 1 por arquivo
        (a Bronze tem ~5.700 arquivos; disparar por arquivo rodaria o Glue milhares de vezes).
  3. Le so os primeiros 64 KB desse arquivo (leitura parcial) e extrai as colunas.
  4. Compara com as colunas da tabela no Glue Data Catalog. So COLUNA NOVA conta como mudanca de
     schema; coluna ausente na amostra pode ser campo opcional (os JSON da origem tem campos opcionais).
  5. Schema IGUAL: registra direto no catalogo as particoes novas (ingest_date=...) com
     BatchCreatePartition - uma chamada de API, sem pagar um crawler.
     Schema DIFERENTE (ou nao verificavel): devolve schema_mudou = true e a Step Function roda o
     crawler da Bronze, que registra as particoes e loga a mudanca de schema.
     (Sem uma das duas coisas o job de faturas, que le pelo catalogo, nao enxergaria os dados novos.)

Saida:
    {"bucket", "key", "tabela", "formato", "arquivo_amostra", "schema_mudou",
     "colunas_novas", "colunas_removidas" (informativo), "particoes_registradas", "motivo"}

Erro lancado (capturado pelo Catch da Step Function -> NotificarFalha):
    ArquivoInvalido: fora da Bronze, formato nao suportado, arquivo/lote vazio, JSON invalido.

Variaveis de ambiente: DB_BRONZE (mro_bronze) | PREFIXO_BRONZE (bronze/)
Permissoes minimas: s3:ListBucket/GetObject na bronze/, glue:GetTable, GetPartitions e
BatchCreatePartition no banco da Bronze, e escrita de logs.
"""
import copy
import csv
import json
import os
from urllib.parse import unquote_plus

import boto3

s3 = boto3.client("s3")
glue = boto3.client("glue")

DB_BRONZE = os.environ.get("DB_BRONZE", "mro_bronze")
PREFIXO_BRONZE = os.environ.get("PREFIXO_BRONZE", "bronze/")
MARCADORES = ("_SUCCESS", "_manifest.json")
FORMATOS = {".jsonl": "json", ".json": "json", ".csv": "csv", ".parquet": "parquet"}
BYTES_AMOSTRA = 64 * 1024


class ArquivoInvalido(Exception):
    """Erro de negocio: o arquivo nao pode entrar no pipeline."""


def _formato(key):
    k = key.lower()
    for ext, fmt in FORMATOS.items():
        if k.endswith(ext):
            return fmt
    return None


def _tabela(key):
    if not key.startswith(PREFIXO_BRONZE):
        raise ArquivoInvalido(f"Arquivo fora da zona bronze: {key}")
    partes = key[len(PREFIXO_BRONZE):].split("/")
    if len(partes) < 2 or not partes[0]:
        raise ArquivoInvalido(f"Caminho sem pasta de tabela: {key}")
    return partes[0]


def _listar(bucket, prefixo):
    """(arquivos, subpastas) diretamente abaixo do prefixo, com paginacao."""
    arquivos, pastas = [], []
    for pag in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefixo, Delimiter="/"):
        arquivos += pag.get("Contents", [])
        pastas += [p["Prefix"] for p in pag.get("CommonPrefixes", [])]
    return arquivos, pastas


def _arquivo_de_dados(bucket, key):
    """Arquivo a inspecionar: o proprio arquivo, ou (marcador) um arquivo da particao mais recente."""
    if not key.endswith(MARCADORES):
        return key
    pasta = key.rsplit("/", 1)[0] + "/"
    arquivos, subpastas = _listar(bucket, pasta)
    candidatos = [a["Key"] for a in arquivos if a["Size"] > 0 and _formato(a["Key"])]
    if not candidatos and subpastas:
        arquivos, _ = _listar(bucket, sorted(subpastas)[-1])  # particao mais recente
        candidatos = [a["Key"] for a in arquivos if a["Size"] > 0 and _formato(a["Key"])]
    if not candidatos:
        raise ArquivoInvalido(f"Lote sem arquivos de dados: {pasta}")
    return sorted(candidatos)[-1]


def _colunas_do_arquivo(bucket, key, formato):
    """Colunas encontradas no inicio do arquivo, ou None quando nao da para verificar."""
    if formato == "parquet":
        return None  # o runtime padrao do Lambda nao tem pyarrow; tratado como "nao verificavel"
    obj = s3.get_object(Bucket=bucket, Key=key, Range=f"bytes=0-{BYTES_AMOSTRA - 1}")
    texto = obj["Body"].read().decode("utf-8", errors="replace")
    linhas = [linha for linha in texto.splitlines() if linha.strip()]
    if not linhas:
        raise ArquivoInvalido(f"Arquivo vazio: {key}")

    if formato == "csv":
        return {c.strip().lower() for c in next(csv.reader([linhas[0]])) if c.strip()}

    # JSON Lines: um objeto por linha, com campos OPCIONAIS (nem toda linha tem todos os campos).
    # Junta as chaves de todas as linhas completas da amostra; a ultima pode ter sido cortada
    # pela leitura parcial. Um array JSON grande tambem pode vir cortado.
    if linhas[0].lstrip().startswith("["):
        return None  # array JSON: nao verificavel pela leitura parcial, nao e erro
    colunas, validas = set(), 0
    for i, linha in enumerate(linhas):
        try:
            registro = json.loads(linha)
        except json.JSONDecodeError:
            if i == len(linhas) - 1 and i > 0:
                break  # ultima linha cortada pela leitura parcial
            raise ArquivoInvalido(f"JSON invalido na linha {i + 1}: {key}")
        if not isinstance(registro, dict) or not registro:
            raise ArquivoInvalido(f"Registro vazio ou que nao e um objeto na linha {i + 1}: {key}")
        colunas |= {c.lower() for c in registro}
        validas += 1
    return colunas


def _tabela_do_catalogo(tabela):
    try:
        return glue.get_table(DatabaseName=DB_BRONZE, Name=tabela)["Table"]
    except glue.exceptions.EntityNotFoundException:
        return None


def _registrar_particoes(bucket, tabela, t):
    """Registra no catalogo as pastas chave=valor que existem no S3 e ainda nao sao particoes."""
    chaves = [c["Name"] for c in t.get("PartitionKeys", [])]
    if len(chaves) != 1:
        return 0
    chave, base = chaves[0], f"{PREFIXO_BRONZE}{tabela}/"
    _, pastas = _listar(bucket, base)
    no_s3 = {p[len(base):].rstrip("/").split("=", 1)[1] for p in pastas
             if p[len(base):].startswith(chave + "=")}
    existentes = set()
    for pag in glue.get_paginator("get_partitions").paginate(DatabaseName=DB_BRONZE, TableName=tabela):
        existentes |= {p["Values"][0] for p in pag["Partitions"]}
    novas = sorted(no_s3 - existentes)
    for i in range(0, len(novas), 100):  # limite da API: 100 particoes por chamada
        entradas = []
        for valor in novas[i:i + 100]:
            sd = copy.deepcopy(t["StorageDescriptor"])
            sd["Location"] = f"s3://{bucket}/{base}{chave}={valor}/"
            entradas.append({"Values": [valor], "StorageDescriptor": sd})
        resp = glue.batch_create_partition(DatabaseName=DB_BRONZE, TableName=tabela,
                                           PartitionInputList=entradas)
        erros = [e for e in resp.get("Errors", [])
                 if e["ErrorDetail"]["ErrorCode"] != "AlreadyExistsException"]
        if erros:
            raise RuntimeError(f"Falha ao registrar particoes: {erros[:3]}")
    return len(novas)


def lambda_handler(event, context):
    bucket = event["bucket"]
    key = event["key"]
    if "%" in key:  # notificacoes do S3 podem chegar com a chave codificada
        key = unquote_plus(key)

    tabela = _tabela(key)
    amostra = _arquivo_de_dados(bucket, key)
    formato = _formato(amostra)
    if not formato:
        raise ArquivoInvalido(f"Formato nao suportado: {amostra}")

    colunas_arquivo = _colunas_do_arquivo(bucket, amostra, formato)
    t = _tabela_do_catalogo(tabela)
    novas, removidas, registradas = [], [], 0

    if t is None:
        schema_mudou, motivo = True, "tabela ainda nao existe no catalogo"
    elif colunas_arquivo is None:
        schema_mudou, motivo = True, f"schema nao verificavel para o formato {formato}; crawler por seguranca"
    else:
        colunas = {c["Name"].lower() for c in t["StorageDescriptor"]["Columns"]}
        particoes = {c["Name"].lower() for c in t.get("PartitionKeys", [])}
        novas = sorted(colunas_arquivo - colunas - particoes)
        # coluna ausente na amostra pode ser so um campo opcional: registra, mas nao dispara crawler
        removidas = sorted(colunas - colunas_arquivo)
        schema_mudou = bool(novas)
        motivo = ("coluna nova na origem (mudanca upstream)" if schema_mudou
                  else "schema compativel com o catalogo")

    if not schema_mudou:
        registradas = _registrar_particoes(bucket, tabela, t)

    saida = {
        "bucket": bucket,
        "key": key,
        "tabela": tabela,
        "formato": formato,
        "arquivo_amostra": amostra,
        "schema_mudou": schema_mudou,
        "colunas_novas": novas,
        "colunas_removidas": removidas,
        "particoes_registradas": registradas,
        "motivo": motivo,
    }
    print(json.dumps({"evento": "validacao_entrada", **saida}))  # log estruturado (CloudWatch Logs)
    return saida
