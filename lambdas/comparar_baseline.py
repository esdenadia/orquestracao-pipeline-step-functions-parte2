"""
Lambda: nadia-sf-comparar-baseline   (Python 3.12)

Penultimo passo da maquina de estados pipeline-mro-principal.

Entrada (montada pela Step Function):
    {"pipeline": "mro-faturas",
     "inicio": "2026-12-15T18:00:00.000Z",     # $$.Execution.StartTime
     "registros_quarentena": "1234"}          # resultado da consulta no Athena (texto)

O que faz:
  1. Calcula a duracao da execucao atual (agora - inicio).
  2. Calcula o BASELINE: media da duracao das execucoes dos ultimos JANELA_DIAS dias, lida da metrica
     customizada PipelineMRO/DuracaoSegundos no CloudWatch.
     - Com menos de MIN_AMOSTRAS execucoes no historico, usa BASELINE_PADRAO_SEG (valor de partida
       medido manualmente: soma das duracoes observadas dos jobs/crawlers do Glue Workflow antigo).
  3. Marca acima_baseline = duracao > baseline * TOLERANCIA (ex.: 30% acima).
  4. Publica a duracao e os registros em quarentena como metricas, alimentando o baseline das
     proximas execucoes e os graficos de observabilidade.

Saida:
    {"duracao_seg", "baseline_seg", "acima_baseline", "amostras_baseline", "registros_quarentena"}

Custo (FinOps): 2 metricas customizadas (cobradas por metrica/mes) + chamadas de API baratas.
Nao usamos alarme do CloudWatch: a decisao "acima do baseline" fica na propria Step Function,
que ja publica no SNS - menos recursos cobrados e uma unica fonte de alerta.

Variaveis de ambiente:
    NAMESPACE (PipelineMRO) | BASELINE_PADRAO_SEG (900) | TOLERANCIA (1.30)
    JANELA_DIAS (30) | MIN_AMOSTRAS (3)

Permissoes minimas: cloudwatch:GetMetricData e cloudwatch:PutMetricData restrito ao namespace
PipelineMRO, e escrita de logs (ver infra/politicas/iam-lambda-comparar-baseline.json).
"""
import datetime as dt
import json
import os

import boto3

cloudwatch = boto3.client("cloudwatch")

NAMESPACE = os.environ.get("NAMESPACE", "PipelineMRO")
BASELINE_PADRAO_SEG = int(os.environ.get("BASELINE_PADRAO_SEG", "900"))
TOLERANCIA = float(os.environ.get("TOLERANCIA", "1.30"))
JANELA_DIAS = int(os.environ.get("JANELA_DIAS", "30"))
MIN_AMOSTRAS = int(os.environ.get("MIN_AMOSTRAS", "3"))


def _data_iso(texto):
    return dt.datetime.fromisoformat(texto.replace("Z", "+00:00"))


def _baseline(pipeline, agora):
    """(baseline_seg, quantidade_de_amostras) a partir do historico da metrica."""
    dimensao = [{"Name": "Pipeline", "Value": pipeline}]
    metrica = {"Namespace": NAMESPACE, "MetricName": "DuracaoSegundos", "Dimensions": dimensao}
    periodo = JANELA_DIAS * 86400  # um unico ponto agregado para a janela inteira
    resp = cloudwatch.get_metric_data(
        MetricDataQueries=[
            {"Id": "media", "MetricStat": {"Metric": metrica, "Period": periodo, "Stat": "Average"}},
            {"Id": "amostras", "MetricStat": {"Metric": metrica, "Period": periodo, "Stat": "SampleCount"}},
        ],
        StartTime=agora - dt.timedelta(days=JANELA_DIAS),
        EndTime=agora,
    )
    valores = {r["Id"]: r["Values"] for r in resp["MetricDataResults"]}
    amostras = int(sum(valores.get("amostras", [])))
    if amostras < MIN_AMOSTRAS or not valores.get("media"):
        return BASELINE_PADRAO_SEG, amostras
    return int(round(valores["media"][0])), amostras


def _publicar(pipeline, duracao_seg, registros_quarentena, agora):
    dimensao = [{"Name": "Pipeline", "Value": pipeline}]
    cloudwatch.put_metric_data(
        Namespace=NAMESPACE,
        MetricData=[
            {"MetricName": "DuracaoSegundos", "Dimensions": dimensao, "Timestamp": agora,
             "Value": duracao_seg, "Unit": "Seconds"},
            {"MetricName": "RegistrosQuarentena", "Dimensions": dimensao, "Timestamp": agora,
             "Value": registros_quarentena, "Unit": "Count"},
        ],
    )


def lambda_handler(event, context):
    pipeline = event.get("pipeline", "mro-faturas")
    agora = dt.datetime.now(dt.timezone.utc)
    duracao_seg = int((agora - _data_iso(event["inicio"])).total_seconds())
    try:
        registros_quarentena = int(event.get("registros_quarentena") or 0)
    except (TypeError, ValueError):
        registros_quarentena = 0

    # baseline calculado ANTES de publicar a execucao atual (para nao se comparar consigo mesma)
    baseline_seg, amostras = _baseline(pipeline, agora)
    acima = duracao_seg > baseline_seg * TOLERANCIA
    _publicar(pipeline, duracao_seg, registros_quarentena, agora)

    saida = {
        "duracao_seg": duracao_seg,
        "baseline_seg": baseline_seg,
        "acima_baseline": acima,
        "amostras_baseline": amostras,
        "registros_quarentena": registros_quarentena,
    }
    print(json.dumps({"evento": "comparacao_baseline", "pipeline": pipeline, **saida}))
    return saida
