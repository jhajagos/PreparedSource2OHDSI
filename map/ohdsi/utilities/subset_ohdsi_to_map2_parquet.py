"""Subset a mapped OHDSI CDM to a list of persons and build the denormalized "map2" tables as parquet.

The map2 tables are the OMOP tables with concept names and codes joined in, julian days for the event dates,
the person's age at the event and the day of the visit on which the event happened. Events are kept only when
they start inside the optional date window, and conditions, procedures, measurements and observations only
when they map to a standard concept (concept_id > 0).

Tables read come from the catalog JSON that the mapper writes (the same file basic_mapped_data_stats.py reads).
Tables are written with Spark, so the output location can be any path Spark can write to (local, s3a://, abfss://,
dbfs:/ ...):

    <output-location>/map2_person.parquet
    <output-location>/map2_visit_occurrence.parquet
    <output-location>/map2_person_visit_occurrence.parquet
    <output-location>/map2_condition_occurrence.parquet
    <output-location>/map2_procedure_occurrence.parquet
    <output-location>/map2_measurement.parquet
    <output-location>/map2_observation.parquet
    <output-location>/map2_drug_exposure.parquet
    <output-location>/map2_death.parquet

With --write-subset-tables the subsetted OMOP tables are also written, as <output-location>/<table>.parquet.
"""

import argparse
import json
import logging
import pprint

from pyspark import SparkConf
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

logging.basicConfig(level=logging.INFO)

# OMOP tables subsetted to the persons
SUBSET_TABLES = ["person", "visit_occurrence", "condition_occurrence", "procedure_occurrence", "measurement",
                 "observation", "drug_exposure", "death"]

# Built in this order: later tables join map2_person and map2_visit_occurrence
MAP2_TABLES = ["person", "visit_occurrence", "person_visit_occurrence", "condition_occurrence",
               "procedure_occurrence", "observation", "measurement", "drug_exposure", "death"]

# map2 tables that later tables join, so they are written and read back before being used
MAP2_TABLES_TO_RELOAD = ["person", "visit_occurrence"]


def julian_day(expression):
    """Julian day number of a date, as Postgres' to_char(date, 'J') gives it"""
    return f"(datediff(cast({expression} as date), date'1970-01-01') + 2440588)"


def date_window(column_name, start_date=None, end_date=None):
    """SQL condition keeping dates in [start_date, end_date); either end may be left open"""
    conditions = []
    if start_date is not None:
        conditions += [f"{column_name} >= date'{start_date}'"]
    if end_date is not None:
        conditions += [f"{column_name} < date'{end_date}'"]
    if conditions:
        return " and ".join(conditions)
    else:
        return "1 = 1"


def map2_queries(start_date=None, end_date=None):
    """Spark SQL for each map2 table. Reads the views concept, care_site, subset_<table> and map2_<table>"""

    def window(column_name):
        return date_window(column_name, start_date, end_date)

    return {
        "person": f"""
select t.*, {julian_day("birth_date")} as birth_julian_day from (
  select p.*,
    make_date(p.year_of_birth, p.month_of_birth, p.day_of_birth) as birth_date,
    c1.concept_name as gender_concept_name,
    c1.concept_code as gender_concept_code,
    c2.concept_name as ethnicity_concept_name,
    c2.concept_code as ethnicity_concept_code,
    c3.concept_name as race_concept_name,
    c3.concept_code as race_concept_code
  from subset_person p
    join concept c1 on c1.concept_id = p.gender_concept_id
    left outer join concept c2 on c2.concept_id = p.ethnicity_concept_id
    left outer join concept c3 on c3.concept_id = p.race_concept_id
  ) t
""",

        "visit_occurrence": f"""
select ttt.*, cast(floor(age_at_visit_start_in_years_fraction) as int) as age_at_visit_start_in_years_int
from (
  select tt.*,
    (visit_start_julian_day - birth_julian_day) / 365.25 as age_at_visit_start_in_years_fraction,
    visit_start_julian_day - birth_julian_day as age_at_visit_start_in_days,
    mp.person_source_value
  from (
    select t.*,
      {julian_day("visit_start_date")} as visit_start_julian_day,
      {julian_day("visit_end_date")} as visit_end_julian_day
    from (
      select vo.*,
        c1.concept_name as visit_concept_name,
        c1.concept_code as visit_concept_code,
        c2.concept_name as visit_type_concept_name,
        c2.concept_code as visit_type_concept_code,
        c3.concept_name as admitting_from_concept_name,
        c4.concept_name as discharged_to_concept_name,
        cs.care_site_name
      from subset_visit_occurrence vo
        left outer join care_site cs on cs.care_site_id = vo.care_site_id
        join concept c1 on vo.visit_concept_id = c1.concept_id
        join concept c2 on vo.visit_type_concept_id = c2.concept_id
        left outer join concept c3 on vo.admitted_from_concept_id = c3.concept_id
        left outer join concept c4 on vo.discharged_to_concept_id = c4.concept_id
      ) t) tt
    join map2_person mp on mp.person_id = tt.person_id) ttt
where {window("visit_start_date")}
""",

        "person_visit_occurrence": f"""
select vo.visit_occurrence_id, p.*
from subset_visit_occurrence vo
  join map2_person p on vo.person_id = p.person_id
where {window("vo.visit_start_date")}
""",

        "condition_occurrence": f"""
select tt.*, cast(floor(tt.condition_start_age_in_years_fraction) as int) as condition_start_age_in_years_int from (
  select t.*,
    (condition_start_julian_day - p.birth_julian_day) / 365.25 as condition_start_age_in_years_fraction,
    (condition_start_julian_day - p.birth_julian_day) as condition_start_age_in_days,
    p.person_source_value
  from (
    select co.*,
      {julian_day("co.condition_start_date")} as condition_start_julian_day,
      c1.concept_name as condition_source_concept_name,
      c1.concept_code as condition_source_concept_code,
      c1.vocabulary_id as condition_source_vocabulary_id,
      c2.concept_name as condition_concept_name,
      c2.concept_code as condition_concept_code,
      c2.vocabulary_id as condition_vocabulary_id,
      c3.concept_name as condition_type_name,
      c3.concept_code as condition_type_concept_code,
      c4.concept_name as condition_status_concept_name,
      c4.concept_code as condition_status_concept_code
    from subset_condition_occurrence co
      join concept c1 on c1.concept_id = co.condition_source_concept_id
      join concept c2 on c2.concept_id = co.condition_concept_id
      join concept c3 on c3.concept_id = co.condition_type_concept_id
      left outer join concept c4 on c4.concept_id = co.condition_status_concept_id
    ) t
    join map2_person p on p.person_id = t.person_id) tt
where condition_concept_id > 0
  and {window("condition_start_date")}
""",

        "procedure_occurrence": f"""
select tt.*, cast(floor(tt.procedure_age_in_years_fraction) as int) as procedure_age_in_years_int from (
  select t.*,
    (procedure_julian_day - p.birth_julian_day) / 365.25 as procedure_age_in_years_fraction,
    (procedure_julian_day - p.birth_julian_day) as procedure_age_in_days,
    procedure_julian_day - visit_start_julian_day as procedure_day_of_visit,
    p.person_source_value
  from (
    select po.*,
      {julian_day("po.procedure_date")} as procedure_julian_day,
      c1.concept_name as procedure_source_concept_name,
      c1.concept_code as procedure_source_concept_code,
      c1.vocabulary_id as procedure_source_vocabulary_id,
      c2.concept_name as procedure_concept_name,
      c2.concept_code as procedure_concept_code,
      c2.vocabulary_id as procedure_vocabulary_id,
      c3.concept_name as procedure_type_concept_name,
      c3.concept_code as procedure_type_concept_code,
      c4.concept_name as modifier_concept_name,
      c4.concept_code as modifier_concept_code,
      c4.vocabulary_id as modifier_concept_vocabulary_id,
      vo.visit_start_julian_day
    from subset_procedure_occurrence po
      left outer join map2_visit_occurrence vo on vo.visit_occurrence_id = po.visit_occurrence_id
      join concept c1 on c1.concept_id = po.procedure_source_concept_id
      join concept c2 on c2.concept_id = po.procedure_concept_id
      join concept c3 on c3.concept_id = po.procedure_type_concept_id
      left outer join concept c4 on c4.concept_id = po.modifier_concept_id) t
    join map2_person p on t.person_id = p.person_id) tt
where procedure_concept_id > 0
  and {window("procedure_date")}
""",

        "observation": f"""
select tt.*, cast(floor(tt.observation_age_in_years_fraction) as int) as observation_age_in_years_int
from (
  select t.*,
    case when has_value_as_number = 0 and has_value_as_concept = 1 then 1 else 0 end as has_value_as_concept_only,
    (t.observation_julian_day - p.birth_julian_day) / 365.25 as observation_age_in_years_fraction,
    (t.observation_julian_day - p.birth_julian_day) as observation_age_in_days,
    observation_julian_day - visit_start_julian_day as observation_day_of_visit,
    cast(observation_datetime as double) as observation_epoch,
    p.person_source_value
  from (
    select o.*,
      {julian_day("o.observation_date")} as observation_julian_day,
      c1.concept_name as observation_source_concept_name,
      c1.concept_code as observation_source_concept_code,
      c1.vocabulary_id as source_vocabulary_id,
      c2.concept_name as observation_concept_name,
      c2.concept_code as observation_concept_code,
      c2.vocabulary_id as concept_vocabulary_id,
      c3.concept_name as value_as_concept_name,
      c3.concept_code as value_as_concept_code,
      c3.vocabulary_id as value_as_concept_vocabulary_id,
      c4.concept_name as unit_concept_name,
      c4.concept_code as unit_concept_code,
      c4.vocabulary_id as unit_concept_vocabulary_id,
      c5.concept_name as qualifier_concept_name,
      vo.visit_start_julian_day,
      case when o.value_as_number is not null then 1 else 0 end as has_value_as_number,
      case when c3.concept_code is not null then 1 else 0 end as has_value_as_concept
    from subset_observation o
      left outer join map2_visit_occurrence vo on vo.visit_occurrence_id = o.visit_occurrence_id
      join concept c1 on o.observation_source_concept_id = c1.concept_id
      join concept c2 on o.observation_concept_id = c2.concept_id
      left outer join concept c3 on o.value_as_concept_id = c3.concept_id
      left outer join concept c4 on o.unit_concept_id = c4.concept_id
      left outer join concept c5 on o.qualifier_concept_id = c5.concept_id) t
    join map2_person p on t.person_id = p.person_id) tt
where observation_concept_id > 0
  and {window("observation_date")}
""",

        "measurement": f"""
select tt.*, cast(floor(tt.measurement_age_in_years_fraction) as int) as measurement_age_in_years_int
from (
  select t.*,
    case when has_value_as_number = 0 and has_value_as_concept = 1 then 1 else 0 end as has_value_as_concept_only,
    (t.measurement_julian_day - p.birth_julian_day) / 365.25 as measurement_age_in_years_fraction,
    (t.measurement_julian_day - p.birth_julian_day) as measurement_age_in_days,
    t.measurement_julian_day - visit_start_julian_day as measurement_day_of_visit,
    cast(measurement_datetime as double) as measurement_epoch,
    p.person_source_value
  from (
    select m.*,
      {julian_day("m.measurement_date")} as measurement_julian_day,
      c1.concept_name as measurement_source_concept_name,
      c1.concept_code as measurement_source_concept_code,
      c1.vocabulary_id as source_vocabulary_id,
      c2.concept_name as measurement_concept_name,
      c2.concept_code as measurement_concept_code,
      c2.vocabulary_id as concept_vocabulary_id,
      c3.concept_name as value_as_concept_name,
      c3.concept_code as value_as_concept_code,
      c3.vocabulary_id as value_as_concept_vocabulary_id,
      c4.concept_name as unit_concept_name,
      c4.concept_code as unit_concept_code,
      c4.vocabulary_id as unit_concept_vocabulary_id,
      c5.concept_name as operator_concept_name,
      vo.visit_start_julian_day,
      case when m.value_as_number is not null then 1 else 0 end as has_value_as_number,
      case when c3.concept_code is not null then 1 else 0 end as has_value_as_concept
    from subset_measurement m
      left outer join map2_visit_occurrence vo on vo.visit_occurrence_id = m.visit_occurrence_id
      join concept c1 on m.measurement_source_concept_id = c1.concept_id
      join concept c2 on m.measurement_concept_id = c2.concept_id
      left outer join concept c3 on m.value_as_concept_id = c3.concept_id
      left outer join concept c4 on m.unit_concept_id = c4.concept_id
      left outer join concept c5 on m.operator_concept_id = c5.concept_id) t
    join map2_person p on p.person_id = t.person_id) tt
where measurement_concept_id > 0
  and {window("measurement_date")}
""",

        "drug_exposure": f"""
select tt.*, cast(floor(drug_exposure_start_age_in_years_fraction) as int) as drug_exposure_start_age_in_years_int from (
  select t.*,
    (t.drug_exposure_start_julian_day - p.birth_julian_day) / 365.25 as drug_exposure_start_age_in_years_fraction,
    (t.drug_exposure_start_julian_day - p.birth_julian_day) as drug_exposure_start_age_in_days,
    drug_exposure_start_julian_day - visit_start_julian_day as drug_exposure_day_of_visit,
    p.person_source_value
  from (
    select de.*,
      {julian_day("de.drug_exposure_start_date")} as drug_exposure_start_julian_day,
      {julian_day("de.drug_exposure_end_date")} as drug_exposure_end_julian_day,
      c1.concept_name as drug_concept_source_name,
      c1.concept_code as drug_concept_source_code,
      c1.vocabulary_id as drug_concept_source_vocabulary_id,
      c2.concept_name as drug_concept_name,
      c2.concept_code as drug_concept_code,
      c2.vocabulary_id as drug_concept_vocabulary_id,
      c3.concept_name as drug_type_concept_name,
      c3.concept_code as drug_type_concept_code,
      c3.vocabulary_id as drug_type_concept_vocabulary_id,
      c4.concept_name as route_concept_name,
      c4.concept_code as route_concept_code,
      c4.vocabulary_id as route_concept_vocabulary_id,
      vo.visit_start_julian_day
    from subset_drug_exposure de
      left outer join map2_visit_occurrence vo on vo.visit_occurrence_id = de.visit_occurrence_id
      join concept c1 on c1.concept_id = de.drug_source_concept_id
      join concept c2 on c2.concept_id = de.drug_concept_id
      left outer join concept c3 on c3.concept_id = de.drug_type_concept_id
      left outer join concept c4 on c4.concept_id = de.route_concept_id
    ) t join map2_person p on t.person_id = p.person_id) tt
where {window("drug_exposure_start_date")}
""",

        "death": """
select d.*, p.person_source_value
from subset_death d
  join map2_person p on d.person_id = p.person_id
""",
    }


def read_person_ids(spark, person_file_path, person_id_column="person_id"):
    """Distinct person_ids from a parquet or a CSV (with a header) file or directory"""
    lower_path = person_file_path.lower().rstrip("/")
    if ".csv" in lower_path:
        person_sdf = spark.read.option("header", True).csv(person_file_path)
    else:
        person_sdf = spark.read.parquet(person_file_path)

    if person_id_column not in person_sdf.columns:
        raise ValueError(f"'{person_file_path}' has no column '{person_id_column}'; columns are {person_sdf.columns}")

    return person_sdf.select(F.col(person_id_column).cast("long").alias("person_id")) \
        .where(F.col("person_id").isNotNull()).distinct()


def subset_tables(table_sdf_dict, person_id_sdf=None):
    """Keep the rows of persons in person_id_sdf; with no person_id_sdf every row is kept"""
    if person_id_sdf is None:
        return dict(table_sdf_dict)
    person_id_sdf = F.broadcast(person_id_sdf)
    return {table: sdf.join(person_id_sdf, on="person_id", how="left_semi") for table, sdf in table_sdf_dict.items()}


def write_parquet(sdf, path, n_partitions=None):
    """Overwrite path with sdf; with n_partitions rows are spread over files by person_id and sorted by it"""
    if n_partitions is not None and "person_id" in sdf.columns:
        sdf = sdf.repartition(n_partitions, "person_id").sortWithinPartitions("person_id")
    sdf.write.mode("overwrite").parquet(path)


def build_map2_tables(spark, table_sdf_dict, concept_sdf, care_site_sdf, output_location, person_id_sdf=None,
                      start_date=None, end_date=None, n_partitions=None, write_subset_tables=False):
    """Subset the OMOP tables to the persons and write the map2 tables to output_location as parquet.

    Returns a dict of the map2 table name to its written path."""

    if not output_location.endswith("/"):
        output_location += "/"

    concept_sdf.createOrReplaceTempView("concept")
    care_site_sdf.createOrReplaceTempView("care_site")

    for table, sdf in subset_tables(table_sdf_dict, person_id_sdf).items():
        if write_subset_tables:
            subset_path = output_location + f"{table}.parquet"
            logging.info(f"Writing subset of '{table}' to '{subset_path}'")
            write_parquet(sdf, subset_path, n_partitions)
            sdf = spark.read.parquet(subset_path)
        sdf.createOrReplaceTempView(f"subset_{table}")

    queries = map2_queries(start_date, end_date)
    written = {}
    for table in MAP2_TABLES:
        map2_name = f"map2_{table}"
        map2_path = output_location + f"{map2_name}.parquet"
        logging.info(f"Writing '{map2_name}' to '{map2_path}'")
        write_parquet(spark.sql(queries[table]), map2_path, n_partitions)
        written[map2_name] = map2_path
        if table in MAP2_TABLES_TO_RELOAD:
            spark.read.parquet(map2_path).createOrReplaceTempView(map2_name)

    return written


def main(spark, catalog, output_location, person_file_path=None, person_id_column="person_id", start_date=None,
         end_date=None, n_partitions=None, write_subset_tables=False):

    ohdsi_catalog = catalog["ohdsi"]
    concept_catalog = catalog["concept"]

    missing = [name for name in SUBSET_TABLES + ["care_site"] if name not in ohdsi_catalog]
    if missing:
        raise ValueError(f"The catalog has no 'ohdsi' entry for: {missing}")

    table_sdf_dict = {table: spark.read.parquet(ohdsi_catalog[table]) for table in SUBSET_TABLES}
    concept_sdf = spark.read.parquet(concept_catalog["concept"])
    care_site_sdf = spark.read.parquet(ohdsi_catalog["care_site"])

    if person_file_path is not None:
        person_id_sdf = read_person_ids(spark, person_file_path, person_id_column).cache()
        logging.info(f"Subsetting to {person_id_sdf.count()} persons from '{person_file_path}'")
    else:
        person_id_sdf = None
        logging.info("No person file given: every person is kept")

    written = build_map2_tables(spark, table_sdf_dict, concept_sdf, care_site_sdf, output_location,
                                person_id_sdf=person_id_sdf, start_date=start_date, end_date=end_date,
                                n_partitions=n_partitions, write_subset_tables=write_subset_tables)

    for map2_name, map2_path in written.items():
        sdf = spark.read.parquet(map2_path)
        logging.info(f"'{map2_name}': {sdf.count()} rows, {sdf.select('person_id').distinct().count()} persons")

    return written


if __name__ == "__main__":

    arg_parser_obj = argparse.ArgumentParser(
        description="Subset a mapped OHDSI CDM to a list of persons and write the denormalized map2 tables as parquet")
    arg_parser_obj.add_argument("-c", "--config-json-file-name", dest="config_json_file_name",
                                default="/root/config/prepared_source_to_ohdsi_config.json.generated.parquet.json",
                                help="Catalog JSON of the mapped tables, as written by the mapper")
    arg_parser_obj.add_argument("-o", "--output-location", dest="output_location", required=True,
                                help="Directory or URI Spark writes the parquet tables to")
    arg_parser_obj.add_argument("-p", "--person-file", dest="person_file_path", default=None,
                                help="Parquet or CSV (with a header) of the persons to keep; every person when left out")
    arg_parser_obj.add_argument("--person-id-column", dest="person_id_column", default="person_id")
    arg_parser_obj.add_argument("--start-date", dest="start_date", default=None,
                                help="Keep events on or after this date (YYYY-MM-DD)")
    arg_parser_obj.add_argument("--end-date", dest="end_date", default=None,
                                help="Keep events before this date (YYYY-MM-DD)")
    arg_parser_obj.add_argument("--n-partitions", dest="n_partitions", type=int, default=None,
                                help="Spread each table over this many files by person_id, sorted by person_id")
    arg_parser_obj.add_argument("--write-subset-tables", dest="write_subset_tables", default=False,
                                action="store_true", help="Also write the subsetted OMOP tables")
    arg_parser_obj.add_argument("-l", "--run-local", dest="run_local", default=False, action="store_true")
    arg_parser_obj.add_argument("--spark-config", dest="spark_config_file_name", default=None)

    arg_obj = arg_parser_obj.parse_args()

    if arg_obj.spark_config_file_name is not None:
        with open(arg_obj.spark_config_file_name, "r") as f:
            extra_spark_configs = json.load(f)
    else:
        extra_spark_configs = {}

    spark_conf_dict = {
        "spark.driver.extraJavaOptions": "-Duser.timezone=GMT",
        "spark.executor.extraJavaOptions": "-Duser.timezone=GMT",
        "spark.sql.session.timeZone": "UTC",
    }
    if arg_obj.run_local:
        spark_conf_dict["spark.driver.memory"] = "16g"

    for key, value in extra_spark_configs.items():
        if key in ("spark.driver.extraJavaOptions", "spark.executor.extraJavaOptions"):
            spark_conf_dict[key] += f" {value}"
        else:
            spark_conf_dict[key] = value

    print("Spark Configuration:")
    pprint.pprint(spark_conf_dict)

    sconf = SparkConf()
    for key, value in spark_conf_dict.items():
        sconf.set(key, value)
    if arg_obj.run_local:
        sconf.setMaster("local[*]")

    spark = SparkSession.builder.config(conf=sconf).appName("SubsetOHDSIToMap2").getOrCreate()

    with open(arg_obj.config_json_file_name) as f:
        catalog = json.load(f)

    main(spark, catalog, arg_obj.output_location, person_file_path=arg_obj.person_file_path,
         person_id_column=arg_obj.person_id_column, start_date=arg_obj.start_date, end_date=arg_obj.end_date,
         n_partitions=arg_obj.n_partitions, write_subset_tables=arg_obj.write_subset_tables)
