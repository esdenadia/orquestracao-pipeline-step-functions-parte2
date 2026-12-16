"""
Teste local das Lambdas, sem AWS: substitui o boto3 por clientes falsos em memoria.
Rodar:  python teste_local_lambdas.py
"""
import datetime as dt
import io
import json
import sys
import types


# ---------------- boto3 falso ----------------
class EntityNotFound(Exception):
    pass


class Paginador:
    def __init__(self, fn):
        self.fn = fn

    def paginate(self, **kw):
        return [self.fn(**kw)]


class FakeS3:
    def __init__(self):
        self.objetos = {}

    def get_paginator(self, nome):
        return Paginador(self._listar)

    def _listar(self, Bucket, Prefix, Delimiter):
        arquivos, pastas = [], set()
        for k, v in sorted(self.objetos.items()):
            if not k.startswith(Prefix):
                continue
            resto = k[len(Prefix):]
            if Delimiter in resto:
                pastas.add(Prefix + resto.split(Delimiter)[0] + Delimiter)
            else:
                arquivos.append({"Key": k, "Size": len(v)})
        return {"Contents": arquivos, "CommonPrefixes": [{"Prefix": p} for p in sorted(pastas)]}

    def get_object(self, Bucket, Key, Range):
        fim = int(Range.split("-")[1])
        return {"Body": io.BytesIO(self.objetos[Key][: fim + 1])}


class FakeGlue:
    class exceptions:
        EntityNotFoundException = EntityNotFound

    def __init__(self):
        self.tabelas, self.particoes = {}, {}

    def get_table(self, DatabaseName, Name):
        if Name not in self.tabelas:
            raise EntityNotFound(Name)
        cols, parts = self.tabelas[Name]
        return {"Table": {"StorageDescriptor": {"Columns": [{"Name": c} for c in cols], "Location": "x"},
                          "PartitionKeys": [{"Name": p} for p in parts]}}

    def get_paginator(self, nome):
        return Paginador(lambda DatabaseName, TableName: {
            "Partitions": [{"Values": [v]} for v in sorted(self.particoes.get(TableName, set()))]})

    def batch_create_partition(self, DatabaseName, TableName, PartitionInputList):
        for p in PartitionInputList:
            assert p["StorageDescriptor"]["Location"].endswith(f"ingest_date={p['Values'][0]}/")
            self.particoes.setdefault(TableName, set()).add(p["Values"][0])
        return {"Errors": []}


class FakeCloudWatch:
    def __init__(self):
        self.historico, self.publicado = [], []

    def get_metric_data(self, **kw):
        if not self.historico:
            return {"MetricDataResults": [{"Id": "media", "Values": []}, {"Id": "amostras", "Values": []}]}
        media = sum(self.historico) / len(self.historico)
        return {"MetricDataResults": [{"Id": "media", "Values": [media]},
                                      {"Id": "amostras", "Values": [len(self.historico)]}]}

    def put_metric_data(self, **kw):
        self.publicado.append(kw)


s3, glue, cw = FakeS3(), FakeGlue(), FakeCloudWatch()
sys.modules["boto3"] = types.SimpleNamespace(client=lambda n: {"s3": s3, "glue": glue, "cloudwatch": cw}[n])

import validar_entrada as ve  # noqa: E402
import comparar_baseline as cb  # noqa: E402

B = "mro-datalake-123456789012-us-east-2"
COLS = ["code", "date", "item", "price", "quantity", "plane_code", "created_at",
        "responsible", "responsible_email", "description"]
glue.tabelas["faturas"] = (COLS, ["ingest_date"])
glue.particoes["faturas"] = {"2025-01-01"}
linha = {c: 1 for c in COLS}
opcional = {c: 1 for c in COLS if c not in ("responsible", "responsible_email", "description")}
for dia in ["2025-01-01", "2025-01-02", "2025-01-03"]:
    # linhas com campos opcionais ausentes + ultima linha cortada (simula a leitura parcial)
    s3.objetos[f"bronze/faturas/ingest_date={dia}/faturas_{dia}_00.json"] = (
        json.dumps(opcional) + "\n" + json.dumps(linha) + "\n" + json.dumps(linha)[:20]).encode()
s3.objetos["bronze/faturas/_SUCCESS"] = b""


def ok(nome, cond):
    print(("OK     " if cond else "FALHOU ") + nome)
    assert cond, nome


# 1) lote via marcador, schema igual -> nao roda crawler e registra as 2 particoes novas
r = ve.lambda_handler({"bucket": B, "key": "bronze/faturas/_SUCCESS"}, None)
ok("marcador escolhe arquivo da particao mais recente", "ingest_date=2025-01-03" in r["arquivo_amostra"])
ok("campos opcionais + linha cortada -> schema_mudou False", r["schema_mudou"] is False)
ok("registra so as particoes que faltam (2)", r["particoes_registradas"] == 2)
ok("catalogo ficou com as 3 particoes", glue.particoes["faturas"] == {"2025-01-01", "2025-01-02", "2025-01-03"})

# 2) rodar de novo nao registra nada (idempotente); chave codificada tambem funciona
r = ve.lambda_handler({"bucket": B, "key": "bronze%2Ffaturas%2F_SUCCESS"}, None)
ok("segunda execucao: 0 particoes (idempotente)", r["particoes_registradas"] == 0)

# 3) coluna nova no upstream -> roda crawler (e nao registra particoes pela Lambda)
s3.objetos["bronze/faturas/ingest_date=2025-01-04/faturas_2025-01-04_00.json"] = \
    (json.dumps({**linha, "currency": "USD"}) + "\n").encode()
r = ve.lambda_handler({"bucket": B, "key": "bronze/faturas/_SUCCESS"}, None)
ok("coluna nova detectada", r["schema_mudou"] and r["colunas_novas"] == ["currency"])
ok("com schema novo quem registra e o crawler", r["particoes_registradas"] == 0)

# 3b) arquivo so com linhas sem os campos opcionais -> nao e mudanca de schema
s3.objetos["bronze/faturas/ingest_date=2025-01-05/faturas_2025-01-05_00.json"] = (json.dumps(opcional) + "\n").encode()
r = ve.lambda_handler({"bucket": B, "key": "bronze/faturas/_SUCCESS"}, None)
ok("so faltam campos opcionais -> nao roda crawler", r["schema_mudou"] is False and "description" in r["colunas_removidas"])

# 4) tabela nova (fora do catalogo) -> crawler por seguranca
s3.objetos["bronze/pecas/pecas.csv"] = b"id,nome\n1,a\n"
r = ve.lambda_handler({"bucket": B, "key": "bronze/pecas/pecas.csv"}, None)
ok("tabela inexistente -> schema_mudou True", r["schema_mudou"] is True)

# 5) erros de negocio -> ArquivoInvalido (cai no Catch)
s3.objetos["bronze/vazia/_SUCCESS"] = b""
for nome, key in [("fora da bronze", "silver/faturas/x.json"),
                  ("formato invalido", "bronze/faturas/x.xlsx"),
                  ("lote sem dados", "bronze/vazia/_SUCCESS")]:
    try:
        ve.lambda_handler({"bucket": B, "key": key}, None)
        ok(nome + " deveria falhar", False)
    except ve.ArquivoInvalido:
        ok(nome + " -> ArquivoInvalido", True)

# 6) baseline: sem historico usa o padrao; com historico usa a media
inicio = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=600)).isoformat().replace("+00:00", "Z")
r = cb.lambda_handler({"pipeline": "mro-faturas", "inicio": inicio, "registros_quarentena": "42"}, None)
ok("sem historico usa baseline padrao (900 s)", r["baseline_seg"] == 900 and r["acima_baseline"] is False)
ok("metricas publicadas no namespace PipelineMRO",
   len(cw.publicado) == 1 and cw.publicado[0]["Namespace"] == "PipelineMRO")

cw.historico = [400, 420, 380]  # media 400 s; 600 s > 400 * 1,3 = 520 -> acima
r = cb.lambda_handler({"pipeline": "mro-faturas", "inicio": inicio, "registros_quarentena": "42"}, None)
ok("com historico usa a media (400 s)", r["baseline_seg"] == 400)
ok("600 s > 520 s -> acima do baseline", r["acima_baseline"] is True)

print("\nTodos os testes passaram.")
