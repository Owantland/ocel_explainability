#!/bin/zsh
# R1-R3 re-run (results_review.md), 2026-11-12. Sequential; each part is resumable.
cd /Users/owantland/Documents/UPD/thesis/ocel_explainability
export PYTHONPATH=.
L=logs/rerun_fidelity_2026-11
for kpi in payorder depart loadtovehicle; do
  for part in agreement fidelity; do
    echo "[$(date '+%F %T')] START $kpi $part" | tee -a $L/progress.log
    /usr/bin/time -l python3 thesis_scripts/rerun_fidelity_and_agreement.py --kpi $kpi --part $part --n-orders 20 --n-traces 50 > $L/${kpi}_${part}.log 2>&1
    echo "[$(date '+%F %T')] END $kpi $part rc=$? maxrss=$(grep 'maximum resident' $L/${kpi}_${part}.log | awk '{print $1}')" | tee -a $L/progress.log
  done
done
echo "[$(date '+%F %T')] ALL DONE" | tee -a $L/progress.log
