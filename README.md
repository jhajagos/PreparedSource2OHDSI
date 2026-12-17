### Scaling EHR (Electronic Health Record) data mapping to the OHDSI CDM 

The goal of this project is to scale the mapping of clinical data to the [OHDSI 
CDM](https://ohdsi.github.io/CommonDataModel/cdm54.html) (Common Data Model). 
The OHDSI CDM is the data standard for data analytics on EHR data.
The scalable compute is provided by using a SPARK (>3.0) compute environment.
Data is written in the [Apache Parquet format](https://parquet.apache.org/)
and can be either directly queried or staged into a relational SQL database.

The mapping from source to OHDSI consists of the following steps:

1. Stage CSV files extracted from the EHR in a SPARK Cluster accessible location
1. Map stage CSV data to PSF (Prepared Source Format) format (See Synthea example) 
1. Stage OHDSI Vocabulary/Concept (TSV) files as parquet file 
1. Map PSF to the OHDSI CDM (Currently supported are 5.4 and 5.3.1 and versions) Parquet Format
1. Register generated parquet files in a database catalog (Delta tables) or insert parquet files into
a relational database.

The mapping scripts writes parquet files in an OHDSI "compatible" format. The generated
parquet files include additional fields not part of the OHDSI CDM. The additional columns
allow the tracking of the initial data provence.

A Docker biuld file is included to map Synthea data to PSF and to OHDSI; see: 
[README.md](map%2Fprepared_source%2Fsynthea%2Fdocker%2FREADME.md).

Before mapping, the PSF to OHDSI step checks the prepared source identifiers and stops, writing
nothing to the CDM, when any of these fails:

1. `s_person_id` is unique in `source_person`
1. `s_encounter_id` is unique in `source_encounter`
1. each `s_encounter_id` belongs to one `s_person_id`, across every prepared source table holding both

Rows marked `i_exclude` and rows without an identifier are not checked. The offending rows of each check
are written as CSV to `<ohdsi_output_location>identifier_checks/<check>.csv` on every run (empty when
the check passes): the source rows for checks 1 and 2, and for check 3 one row per encounter, person and
table, with the number of rows (`g_n_rows`) and of persons sharing the encounter (`g_n_persons`).

To extract a cohort for analysis, `map/ohdsi/utilities/subset_ohdsi_to_map2_parquet.py` keeps the persons
listed in a parquet or CSV file (`-p`, with a `person_id` column) and writes denormalized "map2" tables as
parquet to any location Spark can write (`-o`). Those tables are the OMOP tables with concept names and codes,
julian days, age at the event and day of the visit added. Events can be limited to a date window
(`--start-date`, `--end-date`). It reads the catalog JSON the mapper writes (`-c`):

```bash
python map/ohdsi/utilities/subset_ohdsi_to_map2_parquet.py -c /root/config/prepared_source_to_ohdsi_config.json.generated.parquet.json \
  -p cohort_person_ids.csv -o s3a://bucket/cohort/ --start-date 2017-07-01 --end-date 2025-07-01
```
