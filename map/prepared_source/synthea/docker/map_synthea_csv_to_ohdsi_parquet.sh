#!/usr/bin/env bash

# This script should be utilize after you generated synthetic data. It will map
# the CSV file. It assumes that you have processed the OHDSI vocabulary data
# have mounted them as volume

# Load conda's shell functions directly: `conda activate` fails in a non-interactive
# shell ("Run 'conda init' before 'conda activate'") because ~/.bashrc returns early
# before its conda-init block. Activate before the mapping steps, which need PySpark too.
source /root/miniconda3/etc/profile.d/conda.sh || exit
conda activate PySpark || exit

source ./map_synthea_csv_to_prepared_source.sh || exit

source ./map_prepared_source_to_ohdsi.sh || exit

python basic_mapped_data_stats.py -l --extended-queries --output-csv-files --output-base-directory /data/ohdsi/stats/ || exit