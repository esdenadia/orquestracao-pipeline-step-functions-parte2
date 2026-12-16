# Orquestração de Pipelines de Dados com AWS Step Functions — Parte 2

Projeto da disciplina **Orquestração de Pipelines de Dados com AWS Step Functions**, da Pós-Graduação em Engenharia de Dados (INFNET).

**Aluna:** Nadia Guimarães · **Conta AWS:** 779846812768 (pessoal) · **Região:** us-east-2 (Ohio) · **Glue:** 5.0

A [Parte 1](https://github.com/esdenadia/orquestracao-pipeline-step-functions) projetou a orquestração na conta do laboratório, onde uma política da organização (SCP) bloqueou o KMS, o SNS e o Step Functions. **Nesta Parte 2, tudo foi implantado e executado de verdade numa conta pessoal**: seis execuções reais, com sucesso, carga incremental, mudança de esquema, CDC via JDBC, falha real com retentativas e falha controlada, além da medição de custos.

## A máquina de estados

![Máquina de estados](evidencias/01_exec1_lote_inicial_grafico.png)

`pipeline-mro-principal` é um fluxo **Standard** com 26 estados:

1. O **EventBridge** dispara uma execução por **lote**, quando chega o marcador `bronze/*/_SUCCESS` no S3.
2. A **Lambda `validar_entrada`** confere o lote:
   - recusa lote sem dados (`ArquivoInvalido`);
   - se houver **coluna nova**, manda rodar o crawler da Bronze;
   - se não houver, registra as partições novas no catálogo, sem crawler.
3. Um estado **Parallel** roda dois ramos ao mesmo tempo:
   - Bronze → Silver de faturas;
   - Bronze → Silver de dimensões, seguido do **CDC JDBC** (RDS PostgreSQL), que pode ser ligado e desligado.
4. Depois do Parallel: o job **Silver → Gold**, o crawler Gold, a checagem de **quarentena no Athena** e a **Lambda `comparar_baseline`**.
5. O **SNS** (criptografado com KMS) envia aviso de sucesso, lentidão ou falha.
6. Toda tarefa tem **Retry** com backoff. Esgotadas as tentativas, o **Catch** leva para `NotificarFalha` e depois para o estado **Fail**.

## Execuções reais (16/12/2026)

| # | Cenário | Comando | Resultado | Duração | Transições |
|---|---|---|---|---|---|
| 1 | Lote inicial (1.208.246 faturas, 5.739 arquivos, 240,9 MB) | `disparar` | ✅ SUCCEEDED | **18:39** | 25 |
| 2 | Lote incremental (Job Bookmark + partições pela Lambda) | `lote2` | ✅ SUCCEEDED | **11:00** | 25 |
| 3 | Mudança na origem: coluna nova `currency` | `teste-schema` | ✅ SUCCEEDED, **com crawler da Bronze** | **11:40** | 33 |
| 4 | CDC na fonte JDBC (RDS) | `cdc` | ❌ FAILED: CDC ok, mas faturas falhou **3×** (Retry) e o Catch levou a `NotificarFalha` | 10:08 | — |
| 5 | Reexecução sem dados novos, depois da correção | `disparar` | ✅ SUCCEEDED (idempotente) | **6:56** | — |
| 6 | Falha controlada: lote sem arquivos de dados | `teste-falha` | ❌ FAILED (esperado): `ArquivoInvalido` → Catch → SNS → Fail | 0:01 | — |

| Execução 3: mudança de esquema | Execução 6: falha controlada |
|---|---|
| ![Schema](evidencias/03_exec3_mudanca_schema_grafico.png) | ![Falha](evidencias/06_exec6_falha_grafico.png) |

### A falha real da execução 4 (e a correção)

- **O que aconteceu:** sem faturas novas, o job de faturas encerrava com `sys.exit(0)`. O **Glue 5.0 trata qualquer `sys.exit` como erro** (`SYSTEM_EXIT_ERROR`). O Retry tentou 3 vezes e o Catch tratou a falha. O job **CDC terminou com sucesso** no mesmo lote.
- **A correção:** o job termina pelo fluxo normal quando não há dados novos ([`jobs/job_bronze_silver_faturas.py`](jobs/job_bronze_silver_faturas.py)). A execução 5 confirmou a correção.
- **Lição de FinOps:** retentar um erro que não é transitório gastou **573 DPU-s (~US$ 0,07)** à toa. Melhoria proposta: restringir o `Retry` a erros transitórios (por exemplo, `Glue.ConcurrentRunsExceededException` e `ThrottlingException`).

## Antes × depois

| | Glue Workflow (projeto anterior) | Step Functions (esta entrega) |
|---|---|---|
| Início | Gatilho manual ou agendado | **Evento** S3 → EventBridge, uma execução por lote |
| Crawler da Bronze | Roda sempre | Só quando aparece **coluna nova** (execução 3) |
| Lote sem dados | — | Termina rápido, com sucesso (execução 5: 6:56) |
| Falhas | Execução para | **Retry** com backoff + **Catch** → alerta SNS (execuções 4 e 6) |
| Duração | 9 min 12 s (jobs do pipeline) | Incremental **11:00**; carga inicial **18:39**, que inclui CDC, crawler Gold, Athena e baseline |
| Desempenho | — | Média de 30 dias no CloudWatch: **722,75 s** (4 amostras, de 415 a 1.118 s) |
| Qualidade | Só dentro do job | Também **7.139 registros em quarentena** contados no Athena |
| Notificação | — | SNS com **chave KMS própria** e publicação restrita à Step Function |

## Custos (FinOps)

Consumo do Glue por execução, a US$ 0,44 por DPU-hora (2 workers G.1X), segundo o [`evidencias/metricas.txt`](evidencias/metricas.txt):

| Execução | Faturas | Dimensões | Gold | DPU-s | Custo |
|---|---|---|---|---|---|
| 1 (lote inicial) | 1.224 | 192 | 193 | 1.609 | US$ 0,197 |
| 2 (incremental) | 432 | 239 | 255 | 926 | US$ 0,113 |
| 3 (schema) | 292 | 223 | 245 | 760 | US$ 0,093 |
| 4 (falha real, 3 tentativas) | 573 | 175 | — | 748 | US$ 0,091 |
| 5 (sem dados novos) | 188 | 145 | 195 | 528 | US$ 0,065 |
| **Total dos jobs principais** | | | | **4.571** | **US$ 0,56** |

- **Fonte JDBC** (RDS `db.t4g.micro` + 3 VPC endpoints de interface): cobra **por hora**, ~US$ 0,05/h. Foi apagada logo depois do teste de CDC (`limpar-jdbc`), com ~16 h ligada, ou ~US$ 0,80.
- **Billing do mês** no dia dos testes: **US$ 1,49** acumulado e **US$ 2,09** de previsão. O Budget de US$ 10 ficou **OK**, e o detector de anomalias marcou o aumento.
- **Custo por workload:** as tags `projeto` e `componente` foram ativadas como tags de alocação de custos.
- **Retenção:** logs com 14 dias de retenção e Step Functions em nível `ERROR`. A Bronze expira em 365 dias e a quarentena em 90.

## Segurança

- **SNS `nadia-pipeline-alertas`** criptografado com a chave **`alias/pipeline-mro-sns`** (gerenciada pelo cliente, com rotação). A política do tópico nega publicação a qualquer um que não seja `role-sfn-pipeline-mro` e nega conexões sem TLS.
- **Uma role IAM por componente** (Step Functions, Lambdas, EventBridge, Glue), com menor privilégio e `aws:SourceAccount` nas políticas de confiança.
- **Data Lake:** SSE-S3, bucket só com TLS e e-mail mascarado com SHA-256 (LGPD). Banco RDS privado (`PubliclyAccessible: false`), com senha no Secrets Manager.
- Detalhes em [`docs/entrega2-infraestrutura-e-seguranca.md`](docs/entrega2-infraestrutura-e-seguranca.md).

## Estrutura do repositório

```
stepfunctions/  definição da máquina de estados (ASL)
lambdas/        validar_entrada.py, comparar_baseline.py e teste local (16 verificações)
infra/          stacks CloudFormation 01 a 04 + implantar.sh (CloudShell) + politicas/
jobs/           scripts dos jobs do Glue (com a correção do sys.exit)
dados/          arquivos-base e gerador das 1,2 milhão de faturas
docs/           diagrama, guia de implantação, infraestrutura e segurança, notas da Parte 1
evidencias/     prints das execuções, painel, billing e metricas.txt
```

## Como reproduzir

O passo a passo completo está em [`docs/guia-implantacao.md`](docs/guia-implantacao.md). Resumo, no CloudShell (us-east-2):

```bash
./infra/implantar.sh fundacao && ./infra/implantar.sh dados && ./infra/implantar.sh jobs
./infra/implantar.sh jdbc                                   # RDS: cobra por hora
./infra/implantar.sh stepfunctions SEU-EMAIL@exemplo.com true
./infra/implantar.sh disparar     # depois: lote2, teste-schema, cdc
./infra/implantar.sh limpar-jdbc
./infra/implantar.sh stepfunctions SEU-EMAIL@exemplo.com false
./infra/implantar.sh disparar     # depois: teste-falha, metricas
./infra/implantar.sh limpar       # no final
```
