import pyspark.sql.functions as F
import logging
import csv
import json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType, TimestampType


# Map fields using a dictionary
def map_table_column_names(table_obj, column_map, include_unmatched_columns=False):
    """Helper function for using a dictionary for renaming column names from a table"""
    mapped_columns_list = []

    if not(include_unmatched_columns):
        for column_name in column_map:
            mapped_columns_list += [F.col(column_name).alias(column_map[column_name])]

    else:
        original_column_names = table_obj.columns
        for column_name in original_column_names:
            if column_name in column_map:
                mapped_columns_list += [F.col(column_name).alias(column_map[column_name])]
            else:
                mapped_columns_list += [F.col(column_name)]

    return table_obj.select(*mapped_columns_list)


def column_names_to_align_to(table_obj, output_table_obj, include_unmatched_columns=False):
    """Align column names to a templated source"""

    current_columns = table_obj.columns
    column_list = output_table_obj.fields()

    try:
        data_types = output_table_obj.data_types()
    except AttributeError:
        data_types = {}

    select_list = []
    columns_not_selected = []

    for column in column_list:
        if column in data_types:
            data_type = data_types[column]
        else:
            data_type = "string"

        select_list += [F.lit(None).cast(data_type).alias(column)]

    for column in current_columns:
        if column in column_list:
            select_list[column_list.index(column)] = F.col(column)
        else:
            columns_not_selected += [column]

    if include_unmatched_columns:
        for column in columns_not_selected:
            select_list += [F.col(column)]

    return table_obj.select(*select_list)


def load_true_csv_file(spark_ptr, file_path, is_string_column=None):
    """Load a true CSV file delimited by a ','. Column types are inferred from the values; with
    is_string_column, a function of the lower case column name, the columns it accepts are read as text
    whatever they hold, so that a code such as 2106-3 is not read as a date or 5 as a number."""

    logging.info(f"Loading: '{file_path}'")
    reader = spark_ptr.read.option("header", "true"). \
        option("multiline", "true"). \
        option("quote", '"'). \
        option("escape", "\\") .\
        option("escape", '"')

    inferred_sdf = reader.option("inferSchema", "true").csv(file_path)
    if is_string_column is None:
        return inferred_sdf

    schema = StructType([StructField(field.name, StringType() if is_string_column(field.name.lower()) else field.dataType, True)
                         for field in inferred_sdf.schema.fields])
    return reader.schema(schema).csv(file_path)


def load_csv_to_sparc_df_dict(spark_ptr, file_dict, file_type, base_path, extension, lowercase_columns=True,
                              is_string_column=None):
    """Helper function for loading a dictionary of tables into Spark dataframe; spark_ptr is a pointer
    to the spark instance. is_string_column is passed to load_true_csv_file."""
    sdf_dict = {}

    for file_key in file_dict:
        if file_type in ("csv",):
            sdf_dict[file_key] = load_true_csv_file(spark_ptr, base_path + file_dict[file_key] + extension,
                                                    is_string_column=is_string_column)
            if lowercase_columns:
                columns = sdf_dict[file_key].columns
                select_list = []
                for c in columns:
                    select_list += [F.col(c).alias(c.lower())]

                sdf_dict[file_key] = sdf_dict[file_key].select(*select_list)
        else:
            raise NotImplementedError

    return sdf_dict


def load_local_csv_file(spark_ptr, path_to_file, table_name=None):
    """A quick way to load a table"""
    with open(path_to_file, newline="", mode="r") as f:
        csv_reader = csv.reader(f)
        header = next(csv_reader)
        sdf = spark_ptr.createDataFrame(data=list(csv_reader), schema=header)
        if table_name is not None:
            sdf.createOrReplaceTempView(table_name)
        return sdf


def export_sdf_dict_to_parquet(sdf_dict, base_export_base_path, partitions_by={}):
    """Loads a dictionary where the key is the table_name and points to a spark dataframe; second parameter is the
    location to write file to"""

    for table_name in sdf_dict:
        sdf = sdf_dict[table_name]
        spark_path_to_file = base_export_base_path + table_name + ".parquet"
        logging.info(f"Exporting: '{table_name}' to '{spark_path_to_file}'")
        if table_name in partitions_by:
            partition_by = partitions_by[table_name]
            sdf.repartition(partition_by).write.partitionBy(partition_by).mode('overwrite').parquet(spark_path_to_file)
        else:
            sdf.write.mode('overwrite').parquet(spark_path_to_file)


def load_parquet_from_table_names(spark_ptr, table_names, base_path, extension=".parquet", cache=False):
    """Loads parquet tables that have been exported with export_sdf_dict_to_parquet into a dict"""

    sdf_dict = {}
    for table_name in table_names:
        spark_path_to_file = f"{base_path}{table_name}{extension}"
        logging.info(f"Loading '{table_name}' from '{spark_path_to_file}'")
        sdf_dict[table_name] = spark_ptr.read.parquet(spark_path_to_file)
        if cache:
            sdf_dict[table_name] = sdf_dict[table_name].cache()

    return sdf_dict


def dict_to_dataframe(spark_ptr, dictionary, column_pair):
    """Converts a dictionary into a two column spark DataFrame"""

    collecting_list = []
    for key in dictionary:
        collecting_list += [[key, dictionary[key]]]

    return spark_ptr.createDataFrame(collecting_list, schema=column_pair)


def json_dict_to_dataframe(spark_ptr, json_file_name, column_pair):
    """Converts a dictionary in a JSON file to two column Spark DataFrame"""
    with open(json_file_name) as f:
        dictionary = json.load(f)

    return dict_to_dataframe(spark_ptr, dictionary, column_pair)


def write_parquet_file_and_reload(spark_ptr, sdf, table_name, output_location, partition_by=None):
    """Write Spark Dataframe to a Parquet and then reload it"""

    parquet_path = output_location + table_name + ".parquet"
    logging.info(f"Writing '{parquet_path}'")
    if partition_by is None:
        sdf.write.mode("overwrite").parquet(parquet_path)
    else:
        sdf.write.partitionBy(partition_by).mode('overwrite').parquet(parquet_path)

    sdf = spark_ptr.read.parquet(parquet_path)

    logging.info(f"Reading '{parquet_path}'")

    return sdf, parquet_path


def distinct_and_add_row_id(sdf):

    sdf = sdf.distinct()
    sdf = sdf.withColumn("g_id", F.monotonically_increasing_id())

    return sdf


def create_schema_from_table_object(table_object, add_g_id):
    field_list = table_object.fields()
    try:
        data_types = table_object.data_types()
    except AttributeError:
        data_types = {}

    data_type_map = {"VARCHAR": StringType(), "INTEGER": IntegerType(), "DATE": DateType(),
                     "TIMESTAMP": TimestampType()}

    schema_table_columns = []
    for field in field_list:
        if field in data_types:
            field_data_type_name = data_types[field]
            if "VARCHAR" in field_data_type_name:
                field_data_type = StringType()
            else:
                if field_data_type_name in data_type_map:
                    field_data_type = data_type_map[field_data_type_name]
                else:
                    field_data_type = StringType()
        else:
            field_data_type = StringType()

        schema_table_columns += [StructField(field, field_data_type, True)]

    if add_g_id:
        schema_table_columns += [StructField("g_id", IntegerType(), True)]

    schema = StructType(schema_table_columns)

    return schema


def create_empty_table_from_table_object(spark, table_object, add_g_id=True):
    """Return an empty Spark DataFrame with the columns of a prepared source or OHDSI table object.

    Column types come from create_schema_from_table_object(); with add_g_id, an integer g_id column
    is appended. Used for tables that a source does not populate, so the table is still written
    with the expected columns.

    The DataFrame is built from an empty list rather than spark.sparkContext.emptyRDD(), because
    Spark Connect sessions, which Databricks Connect for Databricks Runtime 13.3 LTS and above
    uses, have no sparkContext or RDD API. An empty list works the same way in a local session.
    """

    schema = create_schema_from_table_object(table_object, add_g_id)

    return spark.createDataFrame([], schema)


def attach_catalog_dict(spark_ptr, table_catalog, domains_to_exclude=None):
  """Takes an output dictionary from the OHDSI mapper and maps tables in the domain"""

  db_cat = {}
  if domains_to_exclude is not None:
      filtered_domains = [dn for dn in table_catalog if dn not in domains_to_exclude]
  else:
      filtered_domains = list(table_catalog.keys())

  for domain in filtered_domains:
    for table in table_catalog[domain]:
      location = table_catalog[domain][table]
      if domain not in db_cat:
          db_cat[domain] = {}
      logging.info(f"Loading '{location}' and attaching to namespace as '{table}'")
      db_cat[domain][table] = spark_ptr.read.parquet(location)
      db_cat[domain][table].createOrReplaceTempView(table)

  return db_cat

# A user's own drug code mappings: a CSV with one row per source code. Each row sets the m_drug_code fields of
# the source_medication rows with that s_drug_code and s_drug_code_type_oid; the mapper tries the m_ code first,
# so the row maps to the user's chosen concept while drug_source_value keeps the source code and name.
USER_DRUG_CODE_MAPPING_KEY_COLUMNS = ["s_drug_code", "s_drug_code_type_oid"]
USER_DRUG_CODE_MAPPING_VALUE_COLUMNS = ["m_drug_code", "m_drug_code_type", "m_drug_code_type_oid"]
USER_DRUG_CODE_MAPPING_OPTIONAL_COLUMNS = ["m_drug_text", "comment"]


def read_user_drug_code_mappings(file_name):
    """Read and check a user's drug code mappings CSV; returns a list of row dicts.

    Required columns: s_drug_code, s_drug_code_type_oid, m_drug_code, m_drug_code_type, m_drug_code_type_oid.
    Optional: m_drug_text, comment. Each required field must be filled in, and a source code may be mapped once.
    """
    required = USER_DRUG_CODE_MAPPING_KEY_COLUMNS + USER_DRUG_CODE_MAPPING_VALUE_COLUMNS
    with open(file_name, newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        header = [c.strip() for c in (reader.fieldnames or [])]
        missing = [c for c in required if c not in header]
        if missing:
            raise ValueError(f"Drug code mappings file '{file_name}' is missing the column(s) {missing}; "
                             f"it needs {required}")
        rows = []
        seen = {}
        for line_number, raw_row in enumerate(reader, start=2):
            row = {(k or "").strip(): (v or "").strip() for k, v in raw_row.items()}
            if not any(row.get(c) for c in required):  # a blank line
                continue
            empty = [c for c in required if not row.get(c)]
            if empty:
                raise ValueError(f"Drug code mappings file '{file_name}', line {line_number}: {empty} must be filled in")
            key = tuple(row[c] for c in USER_DRUG_CODE_MAPPING_KEY_COLUMNS)
            if key in seen:
                raise ValueError(f"Drug code mappings file '{file_name}', line {line_number}: {key} is already "
                                 f"mapped on line {seen[key]}")
            seen[key] = line_number
            rows.append({c: row.get(c) or None for c in required + ["m_drug_text"]})
    return rows


def apply_user_drug_code_mappings(spark_ptr, source_medication_sdf, mapping_rows):
    """Set the m_drug_code fields (and m_drug_text, when the mapping gives one) of the source_medication rows whose
    s_drug_code and s_drug_code_type_oid are in mapping_rows; other rows are unchanged"""
    if not mapping_rows:
        return source_medication_sdf

    columns = USER_DRUG_CODE_MAPPING_KEY_COLUMNS + USER_DRUG_CODE_MAPPING_VALUE_COLUMNS + ["m_drug_text"]
    schema = StructType([StructField(c, StringType(), True) for c in columns])
    mappings_sdf = spark_ptr.createDataFrame([[r[c] for c in columns] for r in mapping_rows], schema=schema)
    mappings_sdf = mappings_sdf.select(*[F.col(c).alias("u_" + c) for c in columns])

    original_columns = source_medication_sdf.columns
    sdf = source_medication_sdf
    for c in USER_DRUG_CODE_MAPPING_VALUE_COLUMNS + ["m_drug_text"]:
        if c not in sdf.columns:
            sdf = sdf.withColumn(c, F.lit(None).cast(StringType()))

    join_condition = [F.col(c).cast(StringType()) == F.col("u_" + c) for c in USER_DRUG_CODE_MAPPING_KEY_COLUMNS]
    sdf = sdf.join(F.broadcast(mappings_sdf), on=join_condition, how="left_outer")

    matched = F.col("u_m_drug_code").isNotNull()
    for c in USER_DRUG_CODE_MAPPING_VALUE_COLUMNS:
        sdf = sdf.withColumn(c, F.when(matched, F.col("u_" + c)).otherwise(F.col(c).cast(StringType())))
    sdf = sdf.withColumn("m_drug_text", F.when(matched & F.col("u_m_drug_text").isNotNull(), F.col("u_m_drug_text"))
                         .otherwise(F.col("m_drug_text").cast(StringType())))

    output_columns = original_columns + [c for c in USER_DRUG_CODE_MAPPING_VALUE_COLUMNS + ["m_drug_text"]
                                         if c not in original_columns]
    return sdf.select(*output_columns)
