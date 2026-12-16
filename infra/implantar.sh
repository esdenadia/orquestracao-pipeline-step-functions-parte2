#!/usr/bin/env bash
# Implantacao do projeto no AWS CloudShell (regiao us-east-2). Rode a partir da pasta do repositorio.
# Uso:  ./infra/implantar.sh <etapa> [argumentos]
#
#   verificar                  -> mostra conta/regiao e testa o acesso a Step Functions, SNS, KMS, Glue e S3
#   fundacao                   -> stack 01: bucket em zonas, IAM do Glue, Catalog, crawlers, workgroup do Athena
#   dados                      -> gera os dados, envia o lote 1 e os scripts, roda o crawler da Bronze
#   jobs                       -> stack 02: jobs Bronze->Silver e Silver->Gold (por script) + Glue Workflow antigo
#   jdbc                       -> stack 03: RDS PostgreSQL + conexao JDBC + CDC; carrega o banco e cataloga
#   stepfunctions EMAIL [true|false]
#                              -> stack 04: maquina de estados, Lambdas, SNS+KMS, EventBridge, painel
#                                 (true/false = incluir o CDC da fonte JDBC; padrao true)
#   workflow                   -> roda o Glue Workflow ANTIGO (ATENCAO: consome o Job Bookmark; nao use junto com a Step Function)
#   disparar                   -> grava o marcador bronze/faturas/_SUCCESS: o EventBridge inicia a maquina
#   lote2                      -> envia o lote 2 + marcador (processamento incremental)
#   teste-falha                -> lote vazio: a Lambda rejeita, o Catch publica [FALHA] e a execucao termina em Fail
#   teste-schema               -> arquivo com uma coluna nova: a maquina roda o crawler da Bronze
#   cdc                        -> altera o cadastro no RDS (insert/update/delete) e dispara a maquina
#   status                     -> ultimas execucoes da maquina de estados
#   metricas                   -> duracao e DPU dos jobs, execucoes e duracao da maquina (para o relatorio)
#   limpar-jdbc                -> apaga so a stack 03 (o RDS e os endpoints cobram por hora)
#   limpar                     -> apaga TUDO (stacks 04, 03, 02, 01 e o conteudo do bucket)
set -euo pipefail

export AWS_REGION="${AWS_REGION:-us-east-2}"
export AWS_DEFAULT_REGION="$AWS_REGION"
PREFIXO="${PREFIXO:-mro}"
STACK1="glue-pd-fundacao"
STACK2="glue-pd-jobs"
STACK3="glue-pd-jdbc"
STACK4="pipeline-mro-stepfunctions"
DIR="$(cd "$(dirname "$0")/.." && pwd)"

bucket() { aws cloudformation describe-stacks --stack-name "$STACK1" \
  --query "Stacks[0].Outputs[?OutputKey=='Bucket'].OutputValue" --output text; }
maquina() { aws cloudformation describe-stacks --stack-name "$STACK4" \
  --query "Stacks[0].Outputs[?OutputKey=='MaquinaArn'].OutputValue" --output text; }

esperar_crawler() {  # inicia um crawler e espera terminar
  aws glue start-crawler --name "$1" 2>/dev/null || true
  sleep 20
  while [ "$(aws glue get-crawler --name "$1" --query Crawler.State --output text)" != "READY" ]; do
    echo "  $(date +%H:%M:%S) crawler $1 rodando..."; sleep 20
  done
  echo "  crawler $1: $(aws glue get-crawler --name "$1" --query Crawler.LastCrawl.Status --output text)"
}

esperar_job() {  # roda um job do Glue e espera terminar
  local id; id=$(aws glue start-job-run --job-name "$1" --query JobRunId --output text)
  while true; do
    local s; s=$(aws glue get-job-run --job-name "$1" --run-id "$id" --query JobRun.JobRunState --output text)
    echo "  $(date +%H:%M:%S) $1: $s"
    case "$s" in SUCCEEDED) return 0;; FAILED|ERROR|TIMEOUT|STOPPED) return 1;; esac
    sleep 30
  done
}

acompanhar() {  # acompanha a execucao mais recente da maquina de estados
  local m; m=$(maquina); sleep 15
  local e; e=$(aws stepfunctions list-executions --state-machine-arn "$m" --max-results 1 \
               --query "executions[0].executionArn" --output text)
  echo "Execucao: $e"
  while true; do
    local s; s=$(aws stepfunctions describe-execution --execution-arn "$e" --query status --output text)
    echo "  $(date +%H:%M:%S) $s"
    case "$s" in RUNNING) sleep 30;; *) break;; esac
  done
  echo "Veja o grafico em: Step Functions > pipeline-mro-principal > execucao mais recente (e o e-mail de alerta)."
}

corrigir_produtos() {  # o classificador CSV customizado do crawler "aceita" o JSON de produtos: corrige a tabela
  local B; B=$(bucket)
  aws glue update-table --database-name "${PREFIXO}_bronze" --table-input "{\"Name\":\"produtos\",\"TableType\":\"EXTERNAL_TABLE\",
    \"Parameters\":{\"classification\":\"json\"},\"StorageDescriptor\":{\"Columns\":[{\"Name\":\"id\",\"Type\":\"int\"},
    {\"Name\":\"product\",\"Type\":\"string\"},{\"Name\":\"category\",\"Type\":\"string\"},{\"Name\":\"price\",\"Type\":\"string\"},
    {\"Name\":\"available\",\"Type\":\"boolean\"}],\"Location\":\"s3://$B/bronze/produtos/\",
    \"InputFormat\":\"org.apache.hadoop.mapred.TextInputFormat\",
    \"OutputFormat\":\"org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat\",
    \"SerdeInfo\":{\"SerializationLibrary\":\"org.openx.data.jsonserde.JsonSerDe\"}}}"
  echo "Tabela ${PREFIXO}_bronze.produtos corrigida para JSON."
}

marcador() { printf '' | aws s3 cp - "s3://$(bucket)/bronze/$1/_SUCCESS"; echo "Marcador enviado: bronze/$1/_SUCCESS"; }

case "${1:-}" in
  verificar)
    aws sts get-caller-identity --query "{conta:Account,usuario:Arn}" --output table
    echo "Regiao: $AWS_REGION"
    for c in "stepfunctions list-state-machines --max-results 1" "sns list-topics" "kms list-aliases --limit 1" \
             "glue get-databases --max-results 1" "s3api list-buckets --max-items 1" "lambda list-functions --max-items 1"; do
      if aws $c >/dev/null 2>&1; then echo "  OK    $c"; else echo "  NEGADO $c"; fi
    done
    echo "Obs.: leitura liberada nao garante criacao. Se uma SCP bloquear, a stack falha e desfaz sozinha.";;

  fundacao)
    aws cloudformation deploy --no-fail-on-empty-changeset --stack-name "$STACK1" --template-file "$DIR/infra/01_fundacao.yaml" \
      --parameter-overrides Prefixo="$PREFIXO" --capabilities CAPABILITY_NAMED_IAM \
      --tags projeto=pipeline-mro componente=datalake
    echo "Bucket: $(bucket)";;

  dados)
    B=$(bucket)
    [ -d "$DIR/dados/saida/lote1" ] || python3 "$DIR/dados/gerar_dados.py"
    echo "Enviando lote 1 (~4.300 arquivos)..."
    aws s3 sync "$DIR/dados/saida/lote1/bronze/" "s3://$B/bronze/" --only-show-errors
    aws s3 cp "$DIR/jobs/" "s3://$B/scripts/" --recursive --exclude "*" --include "*.py" --only-show-errors
    echo "Catalogando a Bronze pela primeira vez (cria as tabelas)..."
    esperar_crawler "crawler_${PREFIXO}_bronze"
    corrigir_produtos;;

  jobs)
    aws cloudformation deploy --no-fail-on-empty-changeset --stack-name "$STACK2" --template-file "$DIR/infra/02_glue_jobs.yaml" \
      --parameter-overrides StackFundacao="$STACK1" UsarJobsVisuais=false \
      --tags projeto=pipeline-mro componente=glue-jobs;;

  jdbc)
    VPC=$(aws ec2 describe-vpcs --filters Name=is-default,Values=true --query "Vpcs[0].VpcId" --output text)
    [ "$VPC" != "None" ] || { echo "Conta sem VPC padrao: crie uma com 'aws ec2 create-default-vpc'"; exit 1; }
    read -r SA ZA SB _ < <(aws ec2 describe-subnets --filters Name=vpc-id,Values="$VPC" Name=default-for-az,Values=true \
      --query "Subnets[].[SubnetId,AvailabilityZone]" --output text | sort -k2 | head -2 | tr '\n' '\t'; echo)
    RT=$(aws ec2 describe-route-tables --filters Name=vpc-id,Values="$VPC" Name=association.main,Values=true \
      --query "RouteTables[0].RouteTableId" --output text)
    echo "VPC $VPC | subnets $SA ($ZA) e $SB | rotas $RT"
    echo "Criando RDS + endpoints (leva ~10-15 min). ATENCAO: cobra por hora; apague com 'limpar-jdbc' depois dos testes."
    aws cloudformation deploy --no-fail-on-empty-changeset --stack-name "$STACK3" --template-file "$DIR/infra/03_jdbc.yaml" \
      --parameter-overrides StackFundacao="$STACK1" VpcId="$VPC" RouteTableId="$RT" SubnetA="$SA" SubnetB="$SB" ZonaSubnetA="$ZA" \
      --capabilities CAPABILITY_NAMED_IAM --tags projeto=pipeline-mro componente=fonte-jdbc
    echo "Carregando o cadastro no banco e catalogando a fonte JDBC..."
    esperar_job job_carga_rds
    esperar_crawler crawler_mro_rds;;

  stepfunctions)
    EMAIL="${2:?Informe o e-mail: ./infra/implantar.sh stepfunctions seu@email.com [true|false]}"
    JDBC="${3:-true}"
    B=$(bucket)
    V=$(cat "$DIR"/lambdas/validar_entrada.py "$DIR"/lambdas/comparar_baseline.py \
          "$DIR"/stepfunctions/pipeline-mro-principal.asl.json | sha1sum | cut -c1-10)
    T=$(mktemp -d)
    for f in validar_entrada comparar_baseline; do
      (cd "$DIR/lambdas" && python3 -m zipfile -c "$T/$f-$V.zip" "$f.py")
      aws s3 cp "$T/$f-$V.zip" "s3://$B/scripts/lambdas/$f-$V.zip" --only-show-errors
    done
    aws s3 cp "$DIR/stepfunctions/pipeline-mro-principal.asl.json" \
      "s3://$B/scripts/stepfunctions/pipeline-mro-principal-$V.asl.json" --only-show-errors
    aws cloudformation deploy --no-fail-on-empty-changeset --stack-name "$STACK4" --template-file "$DIR/infra/04_step_functions.yaml" \
      --parameter-overrides StackFundacao="$STACK1" EmailAlertas="$EMAIL" IncluirJdbc="$JDBC" Versao="$V" \
      --capabilities CAPABILITY_NAMED_IAM --tags projeto=pipeline-mro componente=orquestracao
    echo "Pronto. CONFIRME a assinatura no e-mail '$EMAIL' (link 'Confirm subscription') para receber os alertas.";;

  workflow)
    RUN=$(aws glue start-workflow-run --name wf_mro_pipeline --query RunId --output text)
    echo "Workflow run (orquestracao antiga): $RUN"
    while true; do
      S=$(aws glue get-workflow-run --name wf_mro_pipeline --run-id "$RUN" \
          --query "Run.[Status,Statistics.SucceededActions,Statistics.FailedActions]" --output text)
      echo "  $(date +%H:%M:%S) status/sucesso/falha: $S"
      case "$S" in COMPLETED*|STOPPED*|ERROR*) break;; esac
      sleep 30
    done
    aws glue get-workflow-run --name wf_mro_pipeline --run-id "$RUN" \
      --query "Run.{inicio:StartedOn,fim:CompletedOn,status:Status}" --output table;;

  disparar)
    marcador faturas; acompanhar;;

  lote2)
    aws s3 sync "$DIR/dados/saida/lote2/bronze/" "s3://$(bucket)/bronze/" --only-show-errors
    marcador faturas; acompanhar;;

  teste-falha)
    echo "Lote sem arquivos de dados: a Lambda lanca ArquivoInvalido -> Catch -> e-mail [FALHA] -> estado Fail."
    marcador teste_lote_vazio; acompanhar
    aws s3 rm "s3://$(bucket)/bronze/teste_lote_vazio/" --recursive --only-show-errors;;

  teste-schema)
    B=$(bucket); D="ingest_date=2025-09-01"; T=$(mktemp -d)
    ORIG=$(ls "$DIR"/dados/saida/lote2/bronze/faturas/*/*.json | tail -1)
    # mudanca upstream simulada: a origem passou a enviar a coluna "currency"
    head -50 "$ORIG" | python3 -c 'import sys,json; [print(json.dumps({**json.loads(l), "currency": "USD"})) for l in sys.stdin if l.strip()]' \
      > "$T/faturas_2025-09-01_00.json"
    aws s3 cp "$T/faturas_2025-09-01_00.json" "s3://$B/bronze/faturas/$D/" --only-show-errors
    echo "Arquivo com a coluna nova 'currency' enviado. A maquina deve rodar o crawler da Bronze."
    marcador faturas; acompanhar;;

  cdc)
    esperar_job job_simula_alteracoes_rds
    marcador faturas; acompanhar;;

  status)
    aws stepfunctions list-executions --state-machine-arn "$(maquina)" --max-results 10 \
      --query "executions[].{nome:name,status:status,inicio:startDate,fim:stopDate}" --output table;;

  metricas)
    for J in job_bronze_silver_faturas job_bronze_silver_dimensoes job_cdc_produtos job_silver_gold_modelo; do
      echo "== $J"
      aws glue get-job-runs --job-name "$J" --max-items 6 \
        --query "JobRuns[].{inicio:StartedOn,status:JobRunState,seg:ExecutionTime,dpu_seg:DPUSeconds,workers:NumberOfWorkers}" \
        --output table 2>/dev/null || true
    done
    echo "== Execucoes da maquina de estados"
    aws stepfunctions list-executions --state-machine-arn "$(maquina)" --max-results 20 \
      --query "executions[].[name,status,startDate,stopDate]" --output text |
      python3 -c 'import sys,datetime as d
for l in sys.stdin:
    n,s,i,f=(l.split("\t")+["None"])[:4]; f=f.strip()
    dur="-" if f=="None" else int((d.datetime.fromisoformat(f)-d.datetime.fromisoformat(i)).total_seconds())
    print(f"{s:10} {dur!s:>6} s  {i[:19]}  {n}")'
    echo "== Baseline (CloudWatch PipelineMRO/DuracaoSegundos, 30 dias)"
    aws cloudwatch get-metric-statistics --namespace PipelineMRO --metric-name DuracaoSegundos \
      --dimensions Name=Pipeline,Value=mro-faturas --statistics Average Minimum Maximum SampleCount \
      --start-time "$(date -u -d '-30 days' +%FT%TZ)" --end-time "$(date -u +%FT%TZ)" --period 2592000 \
      --query "Datapoints[0]" --output table;;

  limpar-jdbc)
    aws cloudformation delete-stack --stack-name "$STACK3"
    aws cloudformation wait stack-delete-complete --stack-name "$STACK3"
    echo "Stack JDBC apagada. Para a maquina pular o CDC: ./infra/implantar.sh stepfunctions EMAIL false";;

  limpar)
    B=$(bucket)
    for S in "$STACK4" "$STACK3" "$STACK2"; do
      aws cloudformation delete-stack --stack-name "$S"
      aws cloudformation wait stack-delete-complete --stack-name "$S" || true
    done
    aws s3 rm "s3://$B" --recursive --only-show-errors
    aws cloudformation delete-stack --stack-name "$STACK1"
    aws cloudformation wait stack-delete-complete --stack-name "$STACK1" || true
    echo "Tudo apagado. A chave KMS fica 'pendente de exclusao' por 7 dias (regra da AWS) e depois some.";;

  *) sed -n '2,25p' "$0";;
esac
