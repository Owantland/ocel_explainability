#!/bin/zsh
# 2026-11 re-sweep (plan: resweep-final-protocol). Sequential, one KPI at a time; each
# sweep is resumable (rerunning this script continues unfinished studies).
cd /Users/owantland/Documents/UPD/thesis/ocel_explainability
export PYTHONPATH=.
H=files/hetero_structures
L=logs/resweep_2026-11
run() {  # name db cant kpi graph_dir
  echo "[$(date '+%F %T')] START $1" | tee -a $L/progress.log
  python3 run_pipeline.py --database $2 --cant $3 --kpi-event $4 --graph-dir $5 --stages sweep > $L/$1.log 2>&1
  rc=$?
  echo "[$(date '+%F %T')] END $1 rc=$rc" | tee -a $L/progress.log
}
run iot_evaluatetruckexit   cargo_pickup_iot 2000 EvaluateTruckExit $H/cargo_pickup_iot/2000
run om_payorder             order_management 2000 PayOrder          $H/order_management/2000
run om_packagedelivered     order_management 2000 PackageDelivered  $H/order_management/_packagedelivered_graphs_backup
run logistics_depart        logistics        1000 Depart            $H/logistics/1000_customerorder_depart_backup
run logistics_loadtovehicle logistics        1000 LoadToVehicle     $H/logistics/1000_loadtovehicle_backup
echo "[$(date '+%F %T')] ALL DONE" | tee -a $L/progress.log
