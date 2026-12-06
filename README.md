# Análise Comparativa de Desempenho e Escalabilidade: Hadoop MapReduce vs. Apache Spark

Projeto experimental desenvolvido para avaliar exatidão funcional, escalabilidade volumétrica e impacto do paralelismo entre **Hadoop MapReduce (Java)** e **Apache Spark (PySpark DataFrames)** sobre logs sintéticos de acesso web armazenados no **HDFS** e orquestrados via **YARN**.

---

## 1. Estrutura do Repositório

```text
trabalho-hadoop-spark/
├── gerar_logs.py                  # Gerador determinístico de logs CSV (--semente 42)
├── logs_exemplo.csv               # Base de validação funcional (100 registros, 12 IPs)
├── resultados_esperados.txt       # Gabarito oficial das consultas Q1 a Q5 sobre logs_exemplo.csv
├── mapreduce/
│   ├── Q1TotalAcessos.java        # Job MapReduce Q1 (Total de acessos) com Combiner
│   ├── Q2AcessosPorIp.java        # Job MapReduce Q2 (Acessos por IP) com Combiner
│   └── Q3AcessosPorStatus.java    # Job MapReduce Q3 (Acessos por status HTTP) com Combiner
├── spark/
│   └── consultas.py               # Implementação unificada Q1 a Q5 via PySpark DataFrames
├── rodar_benchmark_oficial.sh     # Script automatizado de coleta (3 repetições por cenário)
├── gerar_graficos.py              # Script Python para geração dos gráficos comparativos (300 DPI)
├── resultados_benchmark.csv       # Tempos medidos (Q2) no YARN para 10k, 1m e 10m registros
├── resultados_paralelismo.csv     # Tempos medidos (Q2) no Spark para local[1], local[2] e local[4]
├── resultados/
│   ├── grafico1_benchmark_q2.png  # Mediana e amplitude (MapReduce vs. Spark YARN)
│   └── grafico2_paralelismo_q2.png# Paralelismo local vs. distribuído (1M registros)
└── relatorio_tecnico.pdf          # Relatório técnico final (até 4 páginas)
```

---

## 2. Geração dos Dados e Ingestão no HDFS

Todos os datasets utilizam semente fixa (`--semente 42`) e escalonamento proporcional de endereços IP distintos (`--ips`) para manter realismo na agregação da consulta Q2:

```bash
# 1. Gerar bases localmente (apenas logs_exemplo.csv é versionado no Git)
python3 gerar_logs.py --registros 100      --saida logs_exemplo.csv --semente 42 --ips 12
python3 gerar_logs.py --registros 10000    --saida logs_10k.csv     --semente 42 --ips 500
python3 gerar_logs.py --registros 1000000  --saida logs_1m.csv      --semente 42 --ips 10000
python3 gerar_logs.py --registros 10000000 --saida logs_10m.csv     --semente 42 --ips 50000

# 2. Enviar para o HDFS
hdfs dfs -mkdir -p /dados/logs
hdfs dfs -put -f logs_exemplo.csv logs_10k.csv logs_1m.csv logs_10m.csv /dados/logs/
```

---

## 3. Compilação e Validação Funcional (`logs_exemplo.csv`)

### 3.1 Hadoop MapReduce (Java)

```bash
mkdir -p mapreduce/build
javac -cp "$(hadoop classpath)" -d mapreduce/build mapreduce/*.java
jar -cvf mapreduce/logs-mr.jar -C mapreduce/build .

# Execução de validação (Q1, Q2 e Q3)
hadoop jar mapreduce/logs-mr.jar Q1TotalAcessos     /dados/logs/logs_exemplo.csv /saida/val_mr_q1
hadoop jar mapreduce/logs-mr.jar Q2AcessosPorIp     /dados/logs/logs_exemplo.csv /saida/val_mr_q2
hadoop jar mapreduce/logs-mr.jar Q3AcessosPorStatus /dados/logs/logs_exemplo.csv /saida/val_mr_q3
```

### 3.2 Apache Spark (PySpark DataFrames)

```bash
# Execução completa das 5 consultas (Q1 a Q5)
spark-submit --master yarn --deploy-mode client \
  --num-executors 2 --executor-cores 1 --executor-memory 512m --driver-memory 512m \
  spark/consultas.py --entrada /dados/logs/logs_exemplo.csv --saida /saida/val_spark --consulta todas
```

Os resultados gerados em `/saida/val_mr_*` e `/saida/val_spark/*` conferem integralmente com o gabarito em `resultados_esperados.txt`.

---

## 4. Reprodução dos Benchmarks e Gráficos

O script `rodar_benchmark_oficial.sh` executa 3 repetições completas de ponta a ponta (incluindo alocação no YARN, leitura do HDFS, processamento e escrita da saída) para cada combinação:

```bash
chmod +x rodar_benchmark_oficial.sh
./rodar_benchmark_oficial.sh
```

Para regenerar os gráficos em alta resolução a partir dos arquivos CSV coletados:

```bash
pip install pandas matplotlib numpy
python3 gerar_graficos.py
```

---

## 5. Síntese dos Resultados (Consulta Q2 — Acessos por IP)

| Cenário / Configuração | 10 mil (~475 KB) | 1 milhão (~47,1 MB) | 10 milhões (~478,1 MB) |
| :--- | :---: | :---: | :---: |
| **Hadoop MapReduce (YARN Cluster)** | **32,98 s** | **36,07 s** | **52,91 s** |
| **Apache Spark (YARN — 2 workers)** | **59,12 s** | **60,32 s** | **69,39 s** |
| **Apache Spark (`local[1]` / `local[2]` / `local[4]`)** | — | **28,02 s / 29,25 s / 31,10 s** | — |