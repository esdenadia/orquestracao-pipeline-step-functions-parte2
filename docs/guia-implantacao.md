# Guia de implantação — conta AWS pessoal

Tudo é feito no **AWS CloudShell** (o terminal da AWS dentro do navegador), na região **us-east-2 (Ohio)**. Não precisa instalar nada no computador.

Os passos marcados com 📸 indicam onde tirar print para o relatório.

**Tempo total:** cerca de 1h30, contando as esperas.
**Custo esperado:** poucos dólares.
- O Glue cobra pelo tempo dos jobs (o projeto anterior inteiro custou US$ 4,61).
- A chave KMS custa cerca de US$ 1 por mês, proporcional aos dias.
- O RDS e os endpoints da fonte JDBC cobram **por hora**. Apague-os com `limpar-jdbc` assim que terminar os testes de CDC.

---

## 0. Antes de começar (no console)

1. Entre na conta pessoal e mude a região para **Ohio (us-east-2)**, no canto superior direito.
2. Crie um **Budget** com alerta por e-mail: em *Billing → Budgets → Create budget → Monthly cost budget*, coloque US$ 10. 📸 `p2_01_budget.png`
3. Abra o **CloudShell**: é o ícone `>_` na barra superior do console.

## 1. Baixar o projeto e verificar a conta

```bash
git clone https://github.com/esdenadia/orquestracao-pipeline-step-functions-parte2.git
cd orquestracao-pipeline-step-functions-parte2
chmod +x infra/implantar.sh
./infra/implantar.sh verificar
```

Todas as linhas devem aparecer como `OK`. Se alguma aparecer como `NEGADO`, pare e me mande o print. 📸 `p2_02_verificar.png`

## 2. Data Lake e dados (cerca de 15 min)

```bash
./infra/implantar.sh fundacao      # bucket em zonas, IAM, Catalog, crawlers, Athena
./infra/implantar.sh dados         # gera 1,2 milhao de faturas, envia o lote 1 e cataloga a Bronze
./infra/implantar.sh jobs          # jobs do Glue (por script) + Workflow antigo
```

📸 `p2_03_s3_zonas.png`: o bucket `mro-datalake-...` no S3, mostrando as pastas.

## 3. Fonte JDBC (cerca de 15 min, **cobra por hora**)

```bash
./infra/implantar.sh jdbc          # RDS PostgreSQL + conexão JDBC; carrega e cataloga o cadastro
```

📸 `p2_04_rds.png`: em *RDS → Databases*, o banco `mro-cadastros`.
📸 `p2_05_conexao_jdbc.png`: em *Glue → Data connections*, a conexão `mro-rds-postgres`.

## 4. Medida "antes" (não precisa rodar)

O tempo do Glue Workflow antigo já foi medido no projeto anterior: **9 min 12 s** para o pipeline completo. Esse é o "antes" da comparação.

Não rode `./infra/implantar.sh workflow` nesta conta. O Workflow consome o Job bookmark do job de faturas, e a primeira execução da Step Function ficaria sem dados novos, o que distorceria o baseline.

## 5. Orquestração com Step Functions

```bash
./infra/implantar.sh stepfunctions SEU-EMAIL@exemplo.com true
```

**Confirme a assinatura:** vai chegar um e-mail da AWS com o link **Confirm subscription**. Sem esse clique, os alertas não chegam.

📸 `p2_07_maquina.png`: em *Step Functions → pipeline-mro-principal*, a aba de definição com o gráfico.
📸 `p2_08_sns_criptografia.png`: em *SNS → Topics → nadia-pipeline-alertas*, a seção *Encryption* mostrando a chave `alias/pipeline-mro-sns`.
📸 `p2_09_kms_rotacao.png`: em *KMS → Customer managed keys → pipeline-mro-sns*, a aba *Key rotation* ativada.

## 6. Execuções de teste

Execute cada comando e espere terminar antes de passar para o próximo.

| # | Comando | O que demonstra | Resultado esperado |
|---|---|---|---|
| 1 | `./infra/implantar.sh disparar` | Orquestração por evento (lote 1) | `SUCCEEDED` + e-mail `[OK]` |
| 2 | `./infra/implantar.sh lote2` | Processamento incremental (bookmark + partições registradas pela Lambda, sem crawler) | `SUCCEEDED`, mais rápido |
| 3 | `./infra/implantar.sh disparar` | Lote sem dados novos (idempotência) | `SUCCEEDED` |
| 4 | `./infra/implantar.sh teste-schema` | Mudança upstream: coluna nova `currency` | O gráfico passa por `IniciarCrawlerBronze` |
| 5 | `./infra/implantar.sh cdc` (antes do `limpar-jdbc`) | Fonte JDBC: insert/update/delete no RDS → CDC | `SUCCEEDED` + log em `mro_silver.cdc_produtos` |
| 6 | `./infra/implantar.sh teste-falha` | Tratamento de falha | `FAILED` + e-mail `[FALHA]` |

Para cada execução: 📸 o gráfico colorido da execução (*Step Functions → pipeline-mro-principal → Executions → abrir a execução*) e 📸 o e-mail recebido.
Nomes sugeridos: `p2_10_exec1_sucesso.png`, `p2_11_exec2_incremental.png`, `p2_12_exec4_schema.png`, `p2_13_exec5_cdc.png`, `p2_14_exec6_falha.png`, `p2_15_emails.png`

As execuções 1 a 3 formam o **baseline**. A partir da 4ª, a Lambda compara cada execução com a média.

## 7. Números para o relatório

```bash
./infra/implantar.sh status
./infra/implantar.sh metricas
```

Copie a saída do `metricas` para um arquivo de texto ou tire um print. Ela mostra a duração e o consumo de DPU de cada job e a duração de cada execução. 📸 `p2_16_metricas.png`

No console:
- 📸 `p2_17_painel.png`: *CloudWatch → Dashboards → pipeline-mro*.
- 📸 `p2_18_athena_quarentena.png`: no Athena (workgroup `mro_wg`), rode
  `SELECT motivo, COUNT(*) FROM mro_silver.quarentena_faturas GROUP BY motivo;`

## 8. Custos por carga de trabalho

1. Em *Billing → Cost allocation tags*, ative as tags **`projeto`** e **`componente`**. Elas levam até 24 h para aparecer.
2. No dia seguinte, abra o *Cost Explorer* agrupado por **Tag: componente** e por **Service**. 📸 `p2_19_custos_componente.png`

Depois do `limpar-jdbc`, atualize a máquina para pular o ramo JDBC:
`./infra/implantar.sh stepfunctions SEU-EMAIL@exemplo.com false` (estado `SemFonteJdbc`).

## 9. Apagar tudo (não esqueça)

```bash
./infra/implantar.sh limpar-jdbc   # logo depois do teste de CDC (RDS e endpoints cobram por hora)
./infra/implantar.sh limpar        # no final do trabalho
```

---

## Se algo der errado

| Sintoma | O que fazer |
|---|---|
| Uma stack ficou em `ROLLBACK_COMPLETE` | Veja o motivo em *CloudFormation → a stack → Events*, apague a stack e rode a etapa de novo. Me mande o print do evento em vermelho. |
| `jdbc`: "Conta sem VPC padrão" | `aws ec2 create-default-vpc` e rode de novo |
| Execução falhou num job do Glue | Abra a execução, clique no passo vermelho e veja a aba *Error*. O link leva aos logs do job. |
| Não chegou e-mail | Confirme a assinatura (passo 5) e veja a caixa de spam |
