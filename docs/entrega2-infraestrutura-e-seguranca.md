# Entrega 2 — Configuração de Infraestrutura e Segurança

**Projeto:** Orquestração do pipeline de dados MRO com AWS Step Functions
**Aluna:** Nádia · **Disciplina:** Orquestração de Pipelines de Dados com AWS Step Functions (INFNET)
**Ambiente:** projetado na conta do laboratório (143568252698) e **implantado na Parte 2 na conta pessoal 779846812768** · região us-east-2 (Ohio)

Este documento descreve (1) a organização das zonas do Data Lake e o ciclo de vida dos dados e
(2) as configurações de segurança: tópico de notificação criptografado, chave KMS, papéis IAM com menor
privilégio, eventos e logs. Os arquivos de configuração citados estão na pasta `infra/politicas/`.

---

## 1. Visão geral da arquitetura

```
 Fonte (arquivos JSON/CSV)                         Glue Data Catalog
        │                                     mro_bronze · mro_silver · Gold
        ▼                                                ▲
 S3  bronze/<tabela>/ingest_date=AAAA-MM-DD/ ─┐          │ crawlers
        │  marcador _SUCCESS do lote          │          │
        ▼                                     │          │
 EventBridge (regra: bronze/*/_SUCCESS) ──► Step Functions  pipeline-mro-principal (Standard)
                                              │
       ┌──────────────────────────────────────┼─────────────────────────────────────┐
       ▼                                      ▼                                     ▼
 Lambda validar entrada        Glue jobs Bronze→Silver (paralelo) → Silver→Gold     Athena (mro_wg)
 (schema mudou? → crawler)     S3 silver/ e gold/ (Parquet + Snappy)                checagem de qualidade
                                              │
                                              ▼
                       Lambda comparar baseline (métricas PipelineMRO no CloudWatch)
                                              │
                                              ▼
                     SNS nadia-pipeline-alertas (criptografado com KMS) → e-mail
```

---

## 2. Organização do Data Lake

Bucket único: `s3://mro-datalake-143568252698-us-east-2/`, organizado em zonas por prefixo
(arquitetura medalhão: Bronze = Raw, Silver = Trusted, Gold = Refined).

| Zona | Prefixo S3 | Banco no catálogo | Conteúdo | Formato | Partição |
|---|---|---|---|---|---|
| **Bronze** (raw) | `bronze/` | `mro_bronze` | Dados como chegaram da fonte: `faturas`, `produtos`, `avioes` | JSON/CSV (original) | `faturas` por `ingest_date` (243 partições) |
| **Silver** (trusted) | `silver/` | `mro_silver` | Dados tipados, validados, deduplicados e com e-mail mascarado: `faturas`, `produtos`, `avioes` | Parquet + Snappy | — (ver melhoria 2.4) |
| **Silver – quarentena** | `silver/quarentena_faturas/` | `mro_silver` | Registros rejeitados, com a coluna `motivo`. Tabela criada pela stack 04 com *partition projection*, para o Athena ler sem crawler | Parquet + Snappy | `data_ingestao` |
| **Gold** (refined) | `gold/` | (catálogo via `crawler_mro_gold`) | Modelo estrela: `fato_faturas`, `dim_tempo`, `dim_produto`, `dim_aeronave`, `agg_gastos_mensais` | Parquet + Snappy | fato por `ano`/`mes`; agregado por `ano` |
| Resultados do Athena | `athena-results/` | — | Saída das consultas (workgroup `mro_wg`) | CSV | — |

### 2.1 Volume (evidência)
- **1.208.246 faturas** na Bronze, em 243 dias de ingestão (contagem no Athena).
- Bronze: **5.741 objetos / 240,9 MB** — `faturas/` tem 5.739 arquivos com média de ~42 KB.
- Prints: `15_s3_zona_bronze.png`, `16_s3_bronze_tamanho_total.png`, `18_athena_contagem_bronze_1208246.png`.

### 2.2 O que acontece em cada passagem de zona
- **Bronze → Silver** (`job_bronze_silver_faturas`): tipagem (inglês → português), chave de produto,
  colunas ano/mês, separação da **quarentena** (preço nulo/≤0, quantidade nula/≤0), filtro de válidos,
  **deduplicação** por `codigo_fatura`, **mascaramento do e-mail com SHA-256**, consolidação em 8 arquivos,
  **Data Quality** com 10 regras (métricas publicadas no CloudWatch).
- **Bronze → Silver** (`job_bronze_silver_dimensoes`): tipagem de produtos e aviões + data da carga.
- **Silver → Gold** (`job_silver_gold_modelo`): modelo estrela **idempotente** (sobrescrita dinâmica de
  partições), versão mais recente de cada dimensão, membro "desconhecido" (-1) para integridade referencial.

### 2.3 Ciclo de vida dos dados — `infra/politicas/s3-ciclo-de-vida.json`

| Regra | Prefixo | Ação | Justificativa |
|---|---|---|---|
| `bronze-reter-365-dias` | `bronze/` | Expira em 365 dias | Mantém o dado bruto por 1 ano para reprocessamento/auditoria |
| `quarentena-reter-90-dias` | `silver/quarentena_faturas/` | Expira em 90 dias | Tempo para analisar e corrigir na origem |
| `resultados-athena-expiram` | `athena-results/` | Expira em 30 dias | Resultado de consulta é descartável |
| `temporarios-expiram` / `sparkui-expira` | `temp/`, `sparkui/` | Expiram em 7 e 30 dias | Arquivos de trabalho do Spark |
| `abortar-uploads-incompletos` | todo o bucket | Aborta uploads incompletos após 7 dias | Evita pagar por partes órfãs |

**Por que não mover a Bronze para classes mais baratas (Standard-IA / Glacier)?** Os arquivos da Bronze
são pequenos (média de ~42 KB). Essas classes cobram um **tamanho mínimo por objeto** (Standard-IA) ou
acrescentam **metadados por objeto** (Glacier), então, para milhares de arquivos pequenos, a transição
**aumentaria** o custo. Com ~241 MB no total, manter a Bronze em Standard até expirar é a opção mais barata.
Silver e Gold não expiram (a Gold pode ser recalculada a partir da Silver a qualquer momento).

### 2.4 Melhorias identificadas
1. Particionar a Silver de faturas por `ano`/`mes` (hoje `partitionKeys=[]`): o Athena e o job Gold lerão menos dados.
2. Manter o **Job bookmark** ativo no `job_bronze_silver_faturas` (usado no projeto anterior: lote 1 em
   7 min 55 s, lote 2 incremental em 3 min 42 s). Sem ele, uma reexecução duplica faturas na Silver e os
   valores somam em dobro na Gold. Atenção: o bookmark tem limite de arquivos recentes por execução
   (no projeto anterior processou 1.000 de 1.467 arquivos novos).
3. Padronizar `code` → `codigo_aeronave` na Silver de aviões (o job Gold espera esse nome).

---

## 3. Segurança dos dados no Data Lake

| Controle | Como está configurado | Evidência |
|---|---|---|
| Criptografia em repouso (S3) | Jobs do Glue usam a security configuration **`mro-sc-sse-s3`** (SSE-S3) | `05b_job_gold_trigger_seguranca.png` |
| Criptografia em trânsito | Política do bucket **nega qualquer acesso sem TLS** (`aws:SecureTransport = false`) | `s3-politica-bucket-tls.json` |
| Acesso público | S3 Block Public Access no bucket (padrão da AWS para buckets novos) | ⏳ confirmar na aba Permissões do bucket |
| Dado pessoal (LGPD) | E-mail do responsável **mascarado com SHA-256** antes de chegar à Silver; na Gold aparece como `email_responsavel_hash` | script do job |
| Qualidade | Quarentena com motivo + 10 regras de Data Quality publicadas no CloudWatch | script do job |
| Identidade do Glue | Jobs rodam com a role dedicada **`mro-glue-service-role`** | `05b_...png` |
| Controle de custo de consulta | Workgroup **`mro_wg`** com limite de **1 GB lido por consulta** | `17_athena_workgroup_limite_1gb.png` |

---

## 4. Tópico de notificação (SNS) com criptografia

### 4.1 Configuração do tópico — `infra/politicas/sns-topico-atributos.json`

| Atributo | Valor | Por quê |
|---|---|---|
| Nome | `nadia-pipeline-alertas` | Nome usado nos 3 estados de notificação da máquina de estados |
| Tipo | **Standard** | Alertas não precisam de ordem estrita; Standard aceita e-mail (FIFO não aceita) |
| Criptografia em repouso | **SSE-KMS** com a chave gerenciada pelo cliente `alias/pipeline-mro-sns` | Mensagens ficam criptografadas no SNS; quem pode usar a chave é controlado pela política dela |
| Criptografia em trânsito | Política do tópico **nega publicação sem TLS** | Mensagem nunca trafega em texto aberto |
| Assinatura das mensagens | `SignatureVersion = 2` (SHA-256) | Assinatura mais forte nas mensagens entregues |
| Assinatura (destino) | E-mail da equipe — exige **confirmação** pelo link enviado | Evita inscrever endereços sem consentimento |
| Tags | `projeto=pipeline-mro`, `componente=notificacoes` | Rastreio de custo por componente |

**Mensagens publicadas pela máquina de estados**

| Estado | Assunto | Quando |
|---|---|---|
| `NotificarSucesso` | `[OK] Pipeline MRO concluido` | Execução terminou dentro do baseline — informa duração e registros em quarentena |
| `NotificarLentidao` | `[ALERTA] Pipeline MRO acima do baseline` | Duração > baseline × 1,3 |
| `NotificarFalha` | `[FALHA] Pipeline MRO` | Qualquer etapa falhou depois de esgotar as retentativas (Catch) |

As mensagens levam só metadados (nome da execução, duração, contagem, tipo de erro) — **nenhum dado de
negócio ou pessoal** trafega pelo e-mail.

### 4.2 Política de acesso do tópico — `infra/politicas/sns-politica-acesso.json`

| Declaração | Efeito |
|---|---|
| `ContaGerenciaOTopico` | Administradores da conta podem configurar o tópico e as assinaturas |
| `SomenteAStepFunctionPublica` | Permite `SNS:Publish` **apenas** à role `role-sfn-pipeline-mro` |
| `NegaPublicacaoDeQualquerOutroPrincipal` | **Deny explícito** a qualquer outro principal — mesmo que outra role tenha `sns:Publish` na sua política IAM, não consegue publicar |
| `ExigeConexaoCriptografadaTLS` | **Deny** a publicações sem TLS |

### 4.3 Chave KMS — `kms-chave-atributos.json` e `kms-politica-chave.json`

| Atributo | Valor |
|---|---|
| Alias | `alias/pipeline-mro-sns` |
| Tipo / uso | Simétrica (`SYMMETRIC_DEFAULT`) / criptografar e descriptografar |
| Rotação automática | **Ativada** (anual) |
| Janela de exclusão | 7 dias (mínimo da AWS; numa conta de produção, 30) |
| Política | A conta administra a chave; a role da Step Function só pode usar `kms:GenerateDataKey` e `kms:Decrypt` **quando a chamada vem do SNS** (`kms:ViaService = sns.us-east-2.amazonaws.com`) |

Resultado: mesmo que alguém obtenha a role da Step Function, ela não consegue usar a chave para nada
além de publicar no SNS.

### 4.4 Situação no ambiente do laboratório
- `kms:CreateKey` e `sns:CreateTopic` foram **negados por uma Service Control Policy (SCP)** da organização
  AWS do laboratório, e o Step Functions aparece como "não suportado neste projeto".
  Prints: `12c_...`, `13a_...`, `13b_...`, `14_...`.
- A SCP prevalece sobre qualquer permissão IAM da conta — exemplo de **governança em camadas**
  (organização → conta → IAM → recurso).
- Por isso a configuração acima está documentada como **referência de implantação**. Ela será aplicada
  numa conta que permita esses serviços (fase 2). Se não for possível usar uma chave própria, a
  alternativa é a chave gerenciada pela AWS `alias/aws/sns`. Ela mantém a criptografia em repouso,
  mas não permite política de chave nem rotação controlada pelo cliente.

### 4.5 Implantação real (Parte 2, conta pessoal 779846812768)
- A pilha `pipeline-mro-stepfunctions` (`infra/04_step_functions.yaml`) criou a chave **`alias/pipeline-mro-sns`**
  (gerenciada pelo cliente, rotação anual ativa) e o tópico **`nadia-pipeline-alertas`** criptografado com ela.
- A política do tópico nega `sns:Publish` a qualquer principal diferente de `role-sfn-pipeline-mro` e nega
  conexões sem TLS (`aws:SecureTransport = false`).
- Nas execuções reais, os estados `NotificarSucesso` e `NotificarFalha` publicaram no tópico sem erro
  (ver `evidencias/`), o que confirma que a Step Function consegue usar a chave **via SNS** e mais ninguém.

---

## 5. Papéis IAM (menor privilégio)

Cada componente tem a sua role, com ações e recursos nomeados (sem `*` onde o serviço permite restringir).

| Role | Assumida por | Pode fazer | Arquivo |
|---|---|---|---|
| `role-sfn-pipeline-mro` | Step Functions | Rodar **só** os 4 jobs (inclusive o CDC) e os 2 crawlers do pipeline; invocar **só** as 2 Lambdas; consultar o Athena **só** no workgroup `mro_wg`; ler **só** a quarentena no S3 e gravar em `athena-results/`; publicar **só** no tópico de alertas; usar a chave KMS **só via SNS**; entregar os próprios logs | `iam-sfn-permissoes.json` |
| `role-lambda-validar-entrada` | Lambda | Ler **só** `bronze/` no S3 e o schema do banco `mro_bronze`; escrever os próprios logs | `iam-lambda-validar-entrada.json` |
| `role-lambda-comparar-baseline` | Lambda | Ler métricas; publicar métricas **só** no namespace `PipelineMRO`; escrever os próprios logs | `iam-lambda-comparar-baseline.json` |
| `role-eventbridge-pipeline-mro` | EventBridge | Iniciar **só** a máquina `pipeline-mro-principal` | `iam-eventbridge-iniciar-sfn.json` |
| `mro-glue-service-role` (existente) | Glue | Executar os jobs/crawlers do Data Lake | — |

Todas as políticas de confiança (`iam-*-trust.json`) exigem `aws:SourceAccount = 143568252698`,
o que impede que o serviço assuma a role em nome de outra conta (proteção contra "confused deputy").

Exceções justificadas ao uso de recurso específico:
- `cloudwatch:GetMetricData` e `cloudwatch:PutMetricData` não aceitam ARN de recurso. A publicação foi
  restringida pela condição `cloudwatch:namespace = PipelineMRO`.
- As ações `logs:*LogDelivery` da Step Function exigem `Resource: "*"` (requisito do serviço para logging).

---

## 6. Orquestração orientada a eventos — `eventbridge-regra-lote-bronze.json`

- Fonte: evento **Object Created** do S3 (o bucket precisa ter as notificações para EventBridge ativadas).
- Filtro: só objetos `bronze/*/_SUCCESS` — o **marcador de fim de lote** gravado pela ingestão.
- Alvo: `pipeline-mro-principal`, usando a role `role-eventbridge-pipeline-mro`.
- Motivo (FinOps): a Bronze tem ~5.700 arquivos. Disparar uma execução por arquivo rodaria o pipeline
  inteiro (Glue) milhares de vezes. Com o marcador, é **uma execução por lote**.
- A Lambda de validação lê um arquivo da partição mais recente.
  - Se aparecer **coluna nova** (mudança na origem), a máquina roda o crawler da Bronze.
  - Se não, a Lambda **registra as partições novas** no catálogo (`BatchCreatePartition`). Sem isso, o
    job de faturas, que lê pelo catálogo, não enxergaria os dados novos, e rodar o crawler a cada lote
    custaria mais.
- Coluna ausente não dispara o crawler, porque os JSON da origem têm campos opcionais.
- O crawler da Bronze usa a política `LOG` para mudanças de schema: a coluna nova é registrada, mas a
  tabela não muda sozinha (contrato de dados controlado).

---

## 7. Observabilidade e retenção de logs

| Fonte | Configuração | Motivo |
|---|---|---|
| Step Functions | Nível **ERROR**, `includeExecutionData = false`, grupo `/aws/vendedlogs/states/pipeline-mro-principal`, **retenção de 14 dias** (`sfn-configuracao-logs.json`) | O histórico completo já fica no console (Standard). Registrar só erros e sem o conteúdo dos dados reduz o volume de logs pagos e evita expor dados |
| Lambdas | Logs estruturados em JSON, retenção de 14 dias | Busca fácil no CloudWatch Logs Insights; custo de armazenamento limitado |
| Glue | Logs em `/aws-glue/jobs/...`; recomendação: retenção de 14 dias | Por padrão os grupos de log não expiram (custo cresce sem limite) |
| Métricas de negócio | Namespace `PipelineMRO`: `DuracaoSegundos` e `RegistrosQuarentena`, por pipeline | Base do **baseline** (média móvel de 30 dias) e dos gráficos |
| Data Quality | Métricas do `dq_silver_faturas` publicadas pelo Glue | Acompanhamento da qualidade por execução |

---

## 8. Implantação como código

Tudo o que está neste documento é criado pelas stacks do CloudFormation em `infra/`, e a **stack 04**
(`04_step_functions.yaml`) é a referência executável:
- a máquina de estados;
- as Lambdas;
- a chave KMS e o tópico SNS;
- as roles;
- a regra do EventBridge;
- os grupos de log com retenção de 14 dias;
- a tabela da quarentena;
- o painel do CloudWatch.

Os arquivos em `infra/politicas/` documentam as mesmas políticas com os nomes da conta do laboratório.
O passo a passo está em `docs/guia-implantacao.md`.

Risco registrado: a quarentena guarda o e-mail **sem máscara**, porque o registro foi rejeitado antes do
hash. Mitigação: expiração em 90 dias, acesso restrito à engenharia e o comentário na coluna. Melhoria
futura: aplicar o hash antes de separar a quarentena.

## 9. Arquivos desta entrega

```
pipeline-mro-principal.asl.json        máquina de estados (Entrega 1)
lambdas/validar_entrada.py             Lambda nadia-sf-validar-entrada
lambdas/comparar_baseline.py           Lambda nadia-sf-comparar-baseline
lambdas/teste_local_lambdas.py         teste local das Lambdas (11 verificações)
infra/politicas/
  iam-sfn-trust.json / iam-sfn-permissoes.json
  iam-lambda-trust.json / iam-lambda-validar-entrada.json / iam-lambda-comparar-baseline.json
  iam-eventbridge-trust.json / iam-eventbridge-iniciar-sfn.json
  eventbridge-regra-lote-bronze.json
  sns-topico-atributos.json / sns-politica-acesso.json
  kms-chave-atributos.json / kms-politica-chave.json
  s3-politica-bucket-tls.json / s3-ciclo-de-vida.json
  sfn-configuracao-logs.json
```
