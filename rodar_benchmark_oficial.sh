#!/usr/bin/env bash
set -e

CSV_PRINCIPAL="resultados_benchmark.csv"
CSV_PARALELISMO="resultados_paralelismo.csv"

echo "framework,configuracao,dataset,consulta,execucao,tempo_segundos" > "$CSV_PRINCIPAL"
echo "framework,configuracao,dataset,consulta,execucao,tempo_segundos" > "$CSV_PARALELISMO"

medir_mr_q2() {
  local ds=$1 exec_num=$2
  local in_path="/dados/logs/logs_${ds}.csv"
  local out_path="/saida/bench_mr_${ds}_q2_r${exec_num}"
  echo "[$(date +%H:%M:%S)] MapReduce Q2 | dataset=$ds | exec=$exec_num/3"
  hdfs dfs -rm -r -f "$out_path" >/dev/null 2>&1 || true
  local t0=$(date +%s.%N)
  hadoop jar mapreduce/logs-mr.jar Q2AcessosPorIp "$in_path" "$out_path" >/dev/null 2>&1
  local t1=$(date +%s.%N)
  local dt=$(python3 -c "print(f'{float($t1) - float($t0):.4f}')")
  echo "MapReduce,YARN_Cluster,$ds,Q2,$exec_num,$dt" | tee -a "$CSV_PRINCIPAL"
}

medir_spark_q2() {
  local ds=$1 cfg=$2 master_arg=$3 extra_args=$4 exec_num=$5 alvo_csv=$6
  local in_path="/dados/logs/logs_${ds}.csv"
  local out_path="/saida/bench_sp_${ds}_${cfg}_r${exec_num}"
  echo "[$(date +%H:%M:%S)] Spark Q2 ($cfg) | dataset=$ds | exec=$exec_num/3"
  hdfs dfs -rm -r -f "$out_path" >/dev/null 2>&1 || true
  local t0=$(date +%s.%N)
  spark-submit --master "$master_arg" $extra_args spark/consultas.py \
    --entrada "$in_path" --saida "$out_path" --consulta Q2 >/dev/null 2>&1
  local t1=$(date +%s.%N)
  local dt=$(python3 -c "print(f'{float($t1) - float($t0):.4f}')")
  echo "Spark,$cfg,$ds,Q2,$exec_num,$dt" | tee -a "$alvo_csv"
}

echo "=== PARTE 1: EXPERIMENTO PRINCIPAL (Q2 - 3 REPETICOES) ==="
for ds in 10k 1m 10m; do
  for r in 1 2 3; do
    medir_mr_q2 "$ds" "$r"
  done
  for r in 1 2 3; do
    medir_spark_q2 "$ds" "yarn_2workers" "yarn" "--deploy-mode client --num-executors 2 --executor-cores 1 --executor-memory 512m --driver-memory 512m" "$r" "$CSV_PRINCIPAL"
  done
done

echo "=== PARTE 2: EXPERIMENTO DE PARALELISMO (Q2 sobre 1m - 3 REPETICOES) ==="
for r in 1 2 3; do
  medir_spark_q2 "1m" "local_1core" "local[1]" "--driver-memory 512m" "$r" "$CSV_PARALELISMO"
done
for r in 1 2 3; do
  medir_spark_q2 "1m" "local_2cores" "local[2]" "--driver-memory 512m" "$r" "$CSV_PARALELISMO"
done
for r in 1 2 3; do
  medir_spark_q2 "1m" "local_4cores" "local[4]" "--driver-memory 512m" "$r" "$CSV_PARALELISMO"
done

echo "=== FINALIZADO COM SUCESSO ==="
