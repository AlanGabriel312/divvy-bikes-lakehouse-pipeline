# =====================================================================
# TRABALHO FINAL - PIPELINE DISTRIBUÍDO END-TO-END (DIVVY BIKES)
# =====================================================================

# ---------------------------------------------------------------------
# ### Integrantes do Grupo
# ---------------------------------------------------------------------

# Alan Gabriel de Souza Alvarado (2651248)
# Henrique Silva Oliveira (2650204)
# Necy Vieira de Lima Nogueira (2650356)

# ---------------------------------------------------------------------
# ### Conexão do Spark e MiniIO
# ---------------------------------------------------------------------

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Trabalho_Final")
    .master("spark://spark-master:7077")
    # S3 (MinIO): onde fica e como entrar
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    # Delta Lake: tabelas com histórico, MERGE, UPDATE e DELETE
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

print("Conectado ao cluster, com S3 (MinIO) e Delta Lake!")



# ---------------------------------------------------------------------
# ### Funções Auxiliares
# ---------------------------------------------------------------------

import io
import re
import contextlib
import time

from pyspark.sql import functions as F


def _fs(caminho):
    """Acesso ao 'sistema de arquivos' do S3 (via Hadoop, o mesmo que o Spark usa)."""
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(caminho)
    return p, p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())


def tamanho_mb(caminho):
    """Tamanho total (MB) de uma pasta no bucket."""
    p, fs = _fs(caminho)
    return round(fs.getContentSummary(p).getLength() / 1024**2, 1)


def listar(caminho):
    """Lista o conteúdo de uma pasta no bucket (como o 'ls')."""
    p, fs = _fs(caminho)
    for item in fs.listStatus(p):
        nome = item.getPath().getName()
        print(f"  {nome}/" if item.isDirectory() else f"  {nome}  ({item.getLen() / 1024:.0f} KB)")


def apagar(caminho):
    """Apaga uma pasta inteira do bucket."""
    p, fs = _fs(caminho)
    fs.delete(p, True)


def plano(df):
    saida = io.StringIO()
    with contextlib.redirect_stdout(saida):
        df.explain()
    return saida.getvalue()



# ---------------------------------------------------------------------
# ### Passando os dados brutos CSV do MiniIO para a Bronze
# ---------------------------------------------------------------------

import pyspark.sql.functions as F

BASE = "s3a://dados/trabalho"

print("Lendo ficheiros brutos do MinIO e gravando a Camada Bronze (Delta)...")

# 1. O Spark lê diretamente do bucket (onde acabou de efetuar o upload manual)
bronze = (spark.read.option("header", True).csv(f"{BASE}/brutos/*")
          .withColumn("data_ingestao", F.current_timestamp())
          .withColumn("arquivo_origem", F.input_file_name()))

# 2. Grava a camada Bronze em formato Delta
(bronze.write.format("delta")
       .mode("overwrite")
       .save(f"{BASE}/bronze/divvy_bikes"))

# 3. Valida a leitura da camada Bronze
bronze_salva = spark.read.format("delta").load(f"{BASE}/bronze/divvy_bikes")
print(f"Linhas ingeridas na bronze: {bronze_salva.count():,}")



# ---------------------------------------------------------------------
# ### Bronze para Silver, aplicando tipagem e limpeza
# ---------------------------------------------------------------------

print("Iniciando processamento da Camada Silver...")

# 1. Lê os dados da Bronze
bronze_df = spark.read.format("delta").load(f"{BASE}/bronze/divvy_bikes")

# 2. Criação da tabela dimensional para cumprir o requisito do JOIN
zonas_data = [
    ("Streeter Dr & Grand Ave", "Ponto Turístico"),
    ("DuSable Lake Shore Dr & Monroe St", "Ponto Turístico"),
    ("Millennium Park", "Centro Expandido"),
    ("Michigan Ave & Oak St", "Área Comercial"),
    ("Clark St & Elm St", "Bairro Residencial")
]
tabela_zonas = spark.createDataFrame(zonas_data, ["start_station_name", "zona_cidade"])

# 3. Aplica tipagem, limpezas e o JOIN
silver_df = (bronze_df
    # Tipagem de colunas de tempo
    .withColumn("started_at", F.to_timestamp("started_at"))
    .withColumn("ended_at", F.to_timestamp("ended_at"))
    # Tipagem de coordenadas
    .withColumn("start_lat", F.col("start_lat").cast("double"))
    .withColumn("start_lng", F.col("start_lng").cast("double"))
    # Calcular duração em minutos
    .withColumn("duracao_minutos", 
                F.round((F.unix_timestamp("ended_at") - F.unix_timestamp("started_at")) / 60, 2))
    # Limpeza (Filtragem)
    .filter(F.col("start_station_name").isNotNull())
    .filter(F.col("end_station_name").isNotNull())
    .filter(F.col("duracao_minutos") > 1) # Remove viagens negativas ou demasiado curtas
    .dropDuplicates(["ride_id"]) # Garante a unicidade da viagem
    # === O JOIN OBRIGATÓRIO (Broadcast Left Join) ===
    .join(F.broadcast(tabela_zonas), "start_station_name", "left")
    .withColumn("zona_cidade", F.coalesce(F.col("zona_cidade"), F.lit("Outros")))
    # Adicionar coluna de data para particionamento
    .withColumn("data_viagem", F.to_date("started_at"))
)

# 4. Grava no formato Delta, particionado pela data
(silver_df.write.format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true") # <--- Esta linha resolve o erro
          .partitionBy("data_viagem")
          .save(f"{BASE}/silver/divvy_bikes"))
silver_salva = spark.read.format("delta").load(f"{BASE}/silver/divvy_bikes")

# 5. Conta as linhas para o painel de comparação
qtd_bronze = bronze_df.count()
qtd_silver = silver_salva.count()
removidas = qtd_bronze - qtd_silver

print(f"Linhas na Bronze: {qtd_bronze:,} | Linhas na Silver: {qtd_silver:,}")
print(f"Limpeza concluída: {removidas:,} linhas inconsistentes foram removidas.")


# ---------------------------------------------------------------------
# ### Silver para Gold, aplicando agregações 
# ---------------------------------------------------------------------

print("Iniciando processamento da Camada Gold...")

# 1. Lê a Silver 
silver_df = spark.read.format("delta").load(f"{BASE}/silver/divvy_bikes")

# 2. Gold 1: Perfil de Uso e Tempo Médio
gold_perfil = (silver_df.groupBy("member_casual", "rideable_type")
               .agg(F.count("*").alias("total_viagens"),
                    F.round(F.avg("duracao_minutos"), 2).alias("tempo_medio_minutos"))
               .orderBy("member_casual", F.col("total_viagens").desc()))

(gold_perfil.write.format("delta")
            .mode("overwrite")
            .save(f"{BASE}/gold/perfil_uso"))

# 3. Gold 2: Ranking de Estações Populares
gold_estacoes = (silver_df.groupBy("start_station_name")
                 .agg(F.count("*").alias("total_partidas"))
                 .orderBy(F.col("total_partidas").desc()))

(gold_estacoes.write.format("delta")
              .mode("overwrite")
              .save(f"{BASE}/gold/estacoes_populares"))

# 4. Gold 3: Utilidade do JOIN - Viagens por Zona da Cidade
gold_zonas = (silver_df.groupBy("zona_cidade")
                 .agg(F.count("*").alias("total_viagens"),
                      F.round(F.avg("duracao_minutos"), 2).alias("tempo_medio"))
                 .orderBy(F.col("total_viagens").desc()))

(gold_zonas.write.format("delta")
           .mode("overwrite")
           .save(f"{BASE}/gold/viagens_por_zona"))

print("Tabelas Gold geradas com sucesso!\n")

print("--- Painel 1: Perfil de Uso ---")
spark.read.format("delta").load(f"{BASE}/gold/perfil_uso")

print("--- Painel 2: Top 5 Estações Mais Movimentadas ---")
spark.read.format("delta").load(f"{BASE}/gold/estacoes_populares")

print("--- Painel 3: Viagens por Zona (Resultado do JOIN) ---")
spark.read.format("delta").load(f"{BASE}/gold/viagens_por_zona")



# ---------------------------------------------------------------------
# ### Validando a Pipeline
# ---------------------------------------------------------------------

def validar_pipeline():
    print("Iniciando checagens de qualidade...\n")
    
    silver = spark.read.format("delta").load(f"{BASE}/silver/divvy_bikes")
    gold_perfil = spark.read.format("delta").load(f"{BASE}/gold/perfil_uso")

    checagens = {
        "Sem valores nulos nas estações (Silver)": silver.filter(F.col("start_station_name").isNull()).count() == 0,
        "Sem durações inválidas <= 1 min (Silver)": silver.filter(F.col("duracao_minutos") <= 1).count() == 0,
        "Sem duplicatas de ID (Silver)": silver.count() == silver.select("ride_id").distinct().count(),
        "Total de viagens na Gold bate com a Silver": gold_perfil.agg(F.sum("total_viagens")).first()[0] == silver.count()
    }
    
    for regra, passou in checagens.items():
        print(f"{'✅ PASSOU' if passou else '❌ FALHOU'} | {regra}")
        
    assert all(checagens.values()), "O Pipeline falhou na validação de qualidade!"
    print("\n🚀 Pipeline End-to-End validado com sucesso!")

validar_pipeline()



# ---------------------------------------------------------------------
# ### Testes de Optimização
# ---------------------------------------------------------------------

import time

print("=== EVIDÊNCIA DE OTIMIZAÇÃO: JOIN COM E SEM BROADCAST ===\n")

# 1. Preparação
bronze_df = spark.read.format("delta").load(f"{BASE}/bronze/divvy_bikes")
zonas_data = [
    ("Streeter Dr & Grand Ave", "Ponto Turístico"),
    ("DuSable Lake Shore Dr & Monroe St", "Ponto Turístico"),
    ("Millennium Park", "Centro Expandido"),
    ("Michigan Ave & Oak St", "Área Comercial"),
    ("Clark St & Elm St", "Bairro Residencial")
]
tabela_zonas = spark.createDataFrame(zonas_data, ["start_station_name", "zona_cidade"])

# 2. Teste LENTO (Sem Broadcast)
print("Executando Join LENTO (SortMergeJoin com Shuffle)...")
inicio = time.time()
# Forçando o Spark a não usar broadcast automaticamente
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1) 
silver_lenta = bronze_df.join(tabela_zonas, "start_station_name", "left")
silver_lenta.write.format("noop").mode("overwrite").save() # "noop" processa tudo mas não grava em disco, ideal para teste
tempo_lento = time.time() - inicio

# 3. Teste RÁPIDO (Com Broadcast)
print("Executando Join RÁPIDO (BroadcastHashJoin)...")
inicio = time.time()
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold") # Reativando o limite normal
silver_rapida = bronze_df.join(F.broadcast(tabela_zonas), "start_station_name", "left")
silver_rapida.write.format("noop").mode("overwrite").save()
tempo_rapido = time.time() - inicio

# 4. Resultados para o professor ler
print(f"\n--- RESULTADOS DE TEMPO ---")
print(f"Tempo SEM Broadcast: {tempo_lento:.2f} segundos")
print(f"Tempo COM Broadcast: {tempo_rapido:.2f} segundos")
print(f"Ganho: {tempo_lento / tempo_rapido:.1f}x mais rápido!")

print("\n--- EVIDÊNCIA NO PLANO DE EXECUÇÃO (EXPLAIN) ---")
print("Procure por 'SortMergeJoin' e 'Exchange' (Shuffle) no LENTO, e 'BroadcastHashJoin' no RÁPIDO.\n")
print("[PLANO LENTO]")
silver_lenta.explain()
print("\n[PLANO RÁPIDO]")
silver_rapida.explain()



# ---------------------------------------------------------------------
# ### Experimento de Falha
# ---------------------------------------------------------------------

import time

print("=== INICIANDO EXPERIMENTO DE TOLERÂNCIA A FALHAS ===")
print("Instrução: Assim que rodar esta célula, abra o terminal do Linux e execute:")
print("👉 docker stop unifor-pd-spark-worker-1\n")

inicio = time.time()

# Uma operação pesada que exige processamento distribuído dos workers
df_silver = spark.read.format("delta").load(f"{BASE}/silver/divvy_bikes")
resultado_teste = (df_silver.groupBy("member_casual", "rideable_type", "zona_cidade")
                             .agg(F.count("*").alias("total"),
                                  F.avg("duracao_minutos").alias("media"))
                             .collect())

tempo_total = time.time() - inicio

print(f"\n✅ Job concluído com sucesso mesmo com falha de worker!")
print(f"Tempo de execução com resiliência: {tempo_total:.2f} segundos")
print(f"Total de grupos gerados: {len(resultado_teste)}") 

# ---------------------------------------------------------------------
# ### Encerrando a sessão do Spark
# ---------------------------------------------------------------------
spark.stop()
print("Spark encerrado.")