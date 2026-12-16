# Notas para o Relatório Técnico e Financeiro — Projeto de Disciplina AWS Step Functions

Arquivo de apoio: tudo o que foi levantado e feito, para montar o PDF final
(`nadia_orquestracaodepipelinesdedadoscomawsstepfunctions_pd.pdf`).
Conta AWS: 143568252698 — região us-east-2 (Ohio). Prints na pasta `PRINTS/`.

---

## 1. Cenário e dados

- Domínio: faturas de manutenção de aeronaves (MRO — Maintenance, Repair and Overhaul).
- Data Lake: bucket `s3://mro-datalake-143568252698-us-east-2/` em zonas (arquitetura medalhão):
  - **Bronze** (`bronze/`, banco `mro_bronze`): dados brutos — tabelas `faturas`, `produtos`, `avioes`.
  - **Silver** (`silver/`, banco `mro_silver`): dados limpos e tipados — `faturas`, `quarentena_faturas`, `produtos`, `avioes`.
  - **Gold** (`gold/`): modelo estrela — `fato_faturas`, `dim_tempo`, `dim_produto`, `dim_aeronave`, `agg_gastos_mensais`.
- Formato: Parquet com compressão Snappy em Silver e Gold.
- **Volume (Athena, 15/12/2026): 1.208.246 faturas** na Bronze, em **243 dias de ingestão** (partições por
  `ingest_date`) → atende o mínimo de 1 milhão de registros. Consulta: 1,766 s, 240,89 MB lidos.
  Print: `18_athena_contagem_bronze_1208246.png`.
- **Tamanho da Bronze (S3):** 5.741 objetos / 240,9 MB — `faturas/` 5.739 arquivos (240,9 MB, média ~42 KB
  por arquivo → problema de "muitos arquivos pequenos", tratado na Silver com repartição em 8 arquivos);
  `produtos/` 1 arquivo (6,4 KB); `avioes/` 1 arquivo (1,2 KB). Prints: `15_s3_zona_bronze.png`,
  `16_s3_bronze_tamanho_total.png`.
- Atende "múltiplos arquivos particionados".
- Fonte JDBC: **já existiu no projeto anterior** (repositório github.com/esdenadia/pipeline-etl-aws-glue):
  RDS PostgreSQL com os cadastros, senha no Secrets Manager, conexão JDBC no Glue, `crawler_mro_rds`
  (banco `mro_rds`), `job_carga_rds` e `job_cdc_produtos` (CDC para `mro_silver.cdc_produtos`).
  Hoje não está implantada nesta conta (o RDS custa enquanto existe). Fase 2: reimplantar com
  `infra/03_jdbc.yaml` do projeto anterior e incluir na máquina de estados.
- Os dados podem ser **regerados** com `dados/gerar_dados.py` do projeto anterior (não é preciso copiar o S3).

## 2. Pipeline existente (antes) — Glue Workflow `wf_mro_pipeline`

Prints: `07_glue_workflow_antes.png`, `07b_...`, `07c_...`, `08_glue_triggers_antes.png`

1. `trg_01_inicio` (sob demanda) → `crawler_mro_bronze`
2. `trg_02_silver` (condicional) → `job_bronze_silver_faturas` + `job_bronze_silver_dimensoes` (em paralelo)
3. `trg_03_gold` (2 condições — espera os dois jobs) → `job_silver_gold_modelo`
4. `trg_04_catalogo_gold` → `crawler_mro_gold`

Última execução: 04/11/2026, concluída com sucesso.

### Destaques dos jobs
- `job_bronze_silver_faturas`: tipagem, chave de produto, colunas ano/mês, **quarentena** de registros inválidos
  (`silver/quarentena_faturas/`, com coluna `motivo`), filtro de válidos, **deduplicação** por `codigo_fatura`,
  **mascaramento do e-mail com SHA-256** (LGPD), redução de arquivos (8 partições),
  **Data Quality** (10 regras, métricas publicadas no CloudWatch).
- `job_bronze_silver_dimensoes`: produtos e aviões, tipagem, `data_carga`.
- `job_silver_gold_modelo`: modelo estrela; **idempotente** (overwrite + partitionOverwriteMode=dynamic);
  dimensões pegam só a versão mais recente (`ultima_foto`); membro "desconhecido" (-1) para integridade
  referencial; fato particionada por ano/mês; parametrizado (`--BUCKET`, `--DB_SILVER`, `--PREFIXO_GOLD`).

## 3. Problemas encontrados e correções (mitigação de riscos)

| # | Problema | Risco | Ação | Status | Prints |
|---|---|---|---|---|---|
| 1 | Filtro `somente_validos` checava só `preco_unitario > 0`, mas a quarentena também separa `quantidade <= 0` | Registro inválido ia para a quarentena **e** para a Silver; regra de DQ `quantidade > 0` falhava | Filtro passou a exigir `preco_unitario > 0 AND quantidade > 0` | ✅ Corrigido 15/12 | `02a_...antes`, `02b_...depois` |
| 2 | Destino `destino_silver_faturas` estava em "Do not update the Data Catalog" | Mudanças de schema não chegariam ao catálogo (Athena/Gold) | Voltou para "Create table... update schema and add new partitions" (`mro_silver.faturas`) | ✅ Corrigido 15/12 | `03a_...antes`, `03b_...depois` |
| 3 | Jobs Bronze→Silver gravam em modo append | Reexecução **duplica** dados; nas faturas os valores somam em dobro na Gold | **Job bookmark** no job de faturas (já usado no projeto anterior — confirmar se segue ativo em Job details); dimensões tratadas na Gold (`ultima_foto`) | ⏳ Confirmar | — |
| 4 | Coluna `code` em `avioes` (Silver) × Gold espera `codigo_aeronave` | Job Gold pode falhar ("coluna não encontrada") | Padronizar o nome no job de dimensões | ⏳ Verificar no 1º teste | — |
| 5 | Silver de faturas sem partição (cria ano/mês mas grava `partitionKeys=[]`) | Athena lê mais dados → mais custo | Avaliar particionar por ano/mês | ⏳ Avaliar | — |
| 6 | Histórico do job Gold tem 2 falhas em 04/11 | Falhas reais justificam Retry/Catch | Retry com backoff + Catch → SNS na Step Function | ✅ No JSON | `05_job_gold_execucoes_baseline.png` |

## 4. Segurança

- Glue roda com a role `mro-glue-service-role` e a security configuration `mro-sc-sse-s3` (criptografia SSE-S3).
  Print: `05b_job_gold_trigger_seguranca.png`.
- E-mail do responsável é mascarado com SHA-256 antes de chegar na Silver (LGPD).

### ⚠️ Criação de chave KMS própria NEGADA pela organização (SCP) — 15/12/2026
- Tentativa: criar uma chave gerenciada pelo cliente (CMK) `alias/pipeline-mro-sns`, simétrica, com tags
  `projeto=pipeline-mro` e `componente=notificacoes`, para criptografar o tópico SNS de alertas.
- Erro: `AccessDeniedException` — a role `AccountFullAccessRole` não está autorizada a executar
  `kms:CreateKey` por **"explicit deny in a service control policy"** da organização
  (`arn:aws:organizations::558678440155:policy/o-mec3nuiddj/service_control_policy/p-0opdcn5d`).
- Interpretação: a conta faz parte de uma AWS Organization (ambiente de laboratório da INFNET). A **SCP
  prevalece sobre qualquer permissão IAM da conta**, inclusive acesso total — exemplo prático de
  **governança em camadas** (organização → conta → IAM).
- Decisão (mitigação): criptografar o tópico SNS com a chave **gerenciada pela AWS `alias/aws/sns`**.
  O requisito de criptografia em repouso continua atendido.
- Limitação a registrar: com a chave gerenciada pela AWS não é possível editar a política da chave
  (controle fino de quem usa) nem permitir que serviços como CloudWatch Alarms/EventBridge publiquem no
  tópico. Mitigação: os alertas são publicados pela própria Step Function (role com menor privilégio).
  Em produção, o recomendado seria uma CMK com política restrita e rotação automática.
- Prints: `12a_kms_chave_revisao_tags.png`, `12b_kms_politica_chave.png`, `12c_kms_createkey_negado_scp.png`.

### ⚠️ Criação de tópico SNS NEGADA pela SCP — 15/12/2026
- Tentativas: `nadia-pipeline-alertas` e `mro-pipeline-alertas` (para testar se a SCP exigia o prefixo
  `mro`, usado em todos os recursos existentes). Ambas negadas: `AuthorizationError` — `SNS:CreateTopic`
  com "explicit deny in a service control policy" (mesma SCP p-0opdcn5d).
- A conta não tem nenhum tópico SNS pré-criado.
- Conclusão: o laboratório bloqueia a criação de tópicos SNS (não é questão de nome).
- Prints: `13a_sns_createtopic_negado_scp.png`, `13b_sns_createtopic_prefixo_mro_negado.png`.
- Encaminhamento: tópico documentado (tipo Standard, criptografia SSE-KMS, política de acesso restrita à
  role da Step Function, tags) como configuração de referência; professor avisado.

### ⚠️ Step Functions NÃO SUPORTADO no projeto/conta — 15/12/2026
- Teste: criar máquina de estado mínima `mro-teste` (Standard, JSONPath, um estado Pass).
- Resultado: banner "This feature isn't supported for this project." ao tentar criar.
- Impacto: a máquina de estados não pode ser implantada nesta conta. A entrega 1 aceita
  "definição visual ou arquivo de configuração" → entregar o JSON (ASL) + o diagrama gerado pelo
  Workflow Studio (aba Design renderiza o JSON mesmo sem criar).
- Print: `14_stepfunctions_nao_suportado.png`.

### Decisão de encaminhamento — 15/12/2026
- Fase 1 (agora): documentar a solução completa a partir da conta do laboratório (pipeline Glue real,
  dados reais, custos reais) + máquina de estados em ASL + configuração do SNS/KMS documentada.
- Fase 2 (depois): replicar o ambiente numa conta que permita Step Functions/SNS/KMS e implantar a
  orquestração (dados da Bronze ~241 MB copiados via CloudShell; infraestrutura via CloudFormation).

## 5. FinOps / custos

- **Limite de gasto mensal da conta: US$ 50** (pausa os recursos ao atingir) — controle rígido.
  Print: `09_limite_gastos_conta.png`.
- Gasto no mês até 15/12: **US$ 1,79** — Glue US$ 1,67 (93,5%), S3 US$ 0,12 (6,5%).
  Print: `10_custos_por_servico.png`. → Conclusão: o custo está quase todo no Glue; otimizações focam nele.
- Aviso de previsão de atingir o limite, mas **nenhum recurso foi pausado de fato** (cost insights).
- **AWS Budget `budget-pipeline-mro`** criado: US$ 10/mês, alertas por e-mail (85% real, 100% real,
  100% previsto). Print: `11_budget_criado.png`.
- Tags padrão para custo por carga de trabalho: `projeto=pipeline-mro` + `componente=<parte>`.
- Custo do job Gold por execução: **0,0708 DPU-hora** (2 DPUs G.1X, ~2 min). Calcular em US$ com o preço
  atual do Glue por DPU-hora em us-east-2 na hora do relatório.
- Otimizações aplicadas/planejadas: crawler Bronze só roda se o schema mudou (o Workflow antigo roda
  sempre); retentativas limitadas; idempotência evita reprocessamento; não deixar sessões de
  Data preview (sessão interativa cobrada por tempo) abertas; retenção curta de logs.

- **Athena workgroup `mro_wg`** com controle de execução **limite de 1 GB de dados verificados por consulta**
  (evita consulta cara por engano). Print: `17_athena_workgroup_limite_1gb.png`.
- Custo da contagem completa da Bronze no Athena: 240,89 MB lidos (preço do Athena é por TB lido — calcular
  com o preço vigente; ordem de grandeza: fração de centavo). Mostra o ganho de ler Parquet/particionado
  nas camadas Silver/Gold em vez dos arquivos brutos.

## 6. Baseline de desempenho (inicial)

- Job Gold, execuções bem-sucedidas em 04/11: **3 min 5 s** e **2 min 7 s** → baseline inicial ≈ 2–3 min.
- Timeout configurado no job: 30 min.

## 7. Máquina de estados (nova orquestração) — `pipeline-mro-principal.asl.json`

Standard (execução longa + auditoria). 21 estados:
ValidarEntrada (Lambda) → SchemaMudou? → [crawler Bronze + espera] → Parallel(faturas, dimensões) →
JobSilverGold → crawler Gold + espera → ChecarQualidade (Athena, contagem da quarentena) →
CompararBaseline (Lambda) → AcimaDoBaseline? → SNS (sucesso / lentidão) ; qualquer falha → Catch → SNS falha → Fail.

Comparação **antes (Glue Workflow) × depois (Step Functions)**: disparo por evento S3/EventBridge,
retentativas com backoff configuráveis, Catch com notificação, checagem de qualidade, comparação com
baseline, crawler condicional (economia).

### Diagrama e validação
- JSON colado no Workflow Studio renderizou **sem erros de validação** (definição ASL válida).
- Diagrama exportado em alta resolução: `PRINTS/20_stepfunctions_diagrama_exportado.png` (e `.svg`).
- Sobre "grafos acíclicos": o **fluxo de dados** é um DAG (Bronze → Silver em paralelo → Gold → catálogo →
  qualidade → baseline → notificação). Os dois únicos ciclos do diagrama são **esperas técnicas
  (polling)** dos crawlers (Aguardar → Verificar → Terminou?), porque `StartCrawler` não tem integração
  síncrona (`.sync`) no Step Functions. O estado Wait não é cobrado pelo tempo parado (só pela transição),
  então o polling a cada 30 s é a opção de menor custo. Todos os caminhos de erro convergem para
  `NotificarFalha` → `FalhaPipeline` (Fail).
