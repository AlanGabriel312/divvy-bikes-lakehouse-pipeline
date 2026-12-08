# Pipeline Distribuído End-to-End — Divvy Bikes

Pipeline de Engenharia de Dados desenvolvido com **Apache Spark (PySpark)**, **Delta Lake** e **MinIO (S3)**, estruturado na **Arquitetura Medalhão** (Bronze, Silver e Gold) para processamento distribuído, governança, otimização de joins e validação de tolerância a falhas com dados de viagens de bicicletas compartilhadas (Divvy Bikes).

## Integrantes do Grupo
* **Alan Gabriel de Souza Alvarado** (2651248)
* **Henrique Silva Oliveira** (2650204)
* **Necy Vieira de Lima Nogueira** (2650356)

---

## Arquitetura e Fluxo do Pipeline

O processamento é executado em cluster Spark (`spark://spark-master:7077`) lendo e gravando tabelas Delta no bucket `s3a://dados/trabalho` hospedado no MinIO:

1. **Ingestão (Raw $\rightarrow$ Bronze):**
   * Leitura dos arquivos `.csv` brutos da pasta `brutos/*`.
   * Adição de metadados de auditoria (`data_ingestao` e `arquivo_origem`).
   * Gravação no formato **Delta** em `bronze/divvy_bikes`.

2. **Tratamento e Enriquecimento (Bronze $\rightarrow$ Silver):**
   * Conversão de tipos (`started_at` e `ended_at` para `timestamp`; `start_lat` e `start_lng` para `double`).
   * Cálculo da duração da viagem em minutos (`duracao_minutos`).
   * Limpeza e deduplicação: remoção de estações nulas, viagens com duração $\le 1$ minuto e duplicatas por `ride_id`.
   * Enriquecimento via **Broadcast Left Join** com uma tabela dimensional de zonas da cidade (`zona_cidade`), preenchendo valores ausentes com `"Outros"`.
   * Gravação em formato **Delta** particionado por `data_viagem` em `silver/divvy_bikes`.

3. **Agregações Analíticas (Silver $\rightarrow$ Gold):**
   * **`gold/perfil_uso`**: Total de viagens e tempo médio agrupados por tipo de usuário (`member_casual`) e tipo de bicicleta (`rideable_type`).
   * **`gold/estacoes_populares`**: Ranking das estações de partida com maior volume de viagens.
   * **`gold/viagens_por_zona`**: Volume de viagens e tempo médio por zona urbana (demonstrando o resultado do enriquecimento via JOIN).

4. **Qualidade de Dados (Data Quality):**
   * Validação automatizada (`validar_pipeline()`) garantindo ausência de nulos em estações, inexistência de durações inválidas, unicidade de `ride_id` e consistência da soma de viagens entre as camadas Silver e Gold.

---

## Experimentos de Engenharia

* **Otimização de Joins:** Comparação de tempo de execução e plano físico (`explain()`) entre `SortMergeJoin` (com *Shuffle*, desabilitando broadcast) e `BroadcastHashJoin` (`F.broadcast()`), evidenciando o ganho de desempenho ao evitar movimentação de dados na rede.
* **Tolerância a Falhas:** Execução de agregação distribuída pesada simulando a queda de um nó trabalhador (`docker stop unifor-pd-spark-worker-1`) durante o processamento, comprovando a resiliência e reexecução automática das tarefas pelo Spark.

---

## Como Executar

### Pré-requisitos
* Cluster **Apache Spark** ativo com suporte ao **Delta Lake** (`io.delta.sql.DeltaSparkSessionExtension`).
* Instância **MinIO** acessível em `http://minio:9000` com o bucket `dados` criado.
* Arquivos CSV do dataset Divvy Bikes carregados em `s3a://dados/trabalho/brutos/`.

### Execução
1. Clone o repositório e suba os arquivos CSV brutos no bucket do MinIO (os CSVs locais são ignorados no repositório via `.gitignore`).
2. Execute o notebook `Trabalho_Final.ipynb` célula a célula ou rode o script diretamente no cluster:
   ```bash
   spark-submit Trabalho_Final.py