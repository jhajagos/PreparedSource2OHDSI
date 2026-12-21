# Rapid mapping of PS to OHDSI

## Building the image

```bash
docker build -t csv2ohdsi:latest ./
```

## Running the container

```bash
docker run -it \
  --name ps2ohdsi --hostname ps2ohdsi \
  -v /home/user/data/vocabulary/20231114:/data/ohdsi/vocabulary  \
  -v /home/user/data/synthea/covid19:/data/ohdsi/output \  
  -v /home/user/data/prepared_source/csv:/data/prepared_source/csv \
  -v /home/user/data/prepared_source/parquet:/data/prepared_source/parquet
  ps2csv:latest /bin/bash 
```

## Mapping to OHDSI


## Your own drug code mappings

A drug can stay unmapped because its code is newer than the vocabulary (a new season's flu vaccine,
for example) or comes from a code system the vocabulary does not have. `drugs_not_mapped_to_standard_concepts.csv`
in the stats output lists them. Each user can map these codes in a CSV of their own and name it in
the config JSON:

```json
"user_drug_code_mappings_file": "/root/phr_config/drug_code_mappings.csv"
```

```csv
s_drug_code,s_drug_code_type_oid,m_drug_code,m_drug_code_type,m_drug_code_type_oid,m_drug_text,comment
1234567,2.16.840.1.113883.6.88,153,CVX,2.16.840.1.113883.12.292,,an RxNorm code the vocabulary does not have yet
```

`stage_streamlined_prepared_source.py` sets the `m_drug_code` fields of every `source_medication` row
whose `s_drug_code` and `s_drug_code_type_oid` match a row of the file, and logs how many rows it changed.
The mapper tries the `m_` code first, so the row maps to the chosen concept, while `drug_source_value` keeps
the source code and name. The `m_drug_code_type_oid` must be a code system in
`map/ohdsi/mappings/oid_to_vocabulary_id.json` (RxNorm is `2.16.840.1.113883.6.88`, CVX
`2.16.840.1.113883.12.292`, NDC `2.16.840.1.113883.6.69`). `m_drug_text` and `comment` are optional;
each source code can be mapped once. Without the key, staging is unchanged.
