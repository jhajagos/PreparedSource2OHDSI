# Detailed instructions for running

## Setting up SPARK environment

A Spark environment is required to run the transform 
scripts. Two examples are given using the widely used
Databricks Spark environment or running locally.

### Setting up Databricks development environment

Earlier versions of these instructions installed `databricks-connect==12.2.14` and set it up
with `databricks-connect configure`. That is the legacy Databricks Connect, for Databricks
Runtime 12.2 LTS and below. It is deprecated, and those runtimes are past end of support:
https://docs.databricks.com/dev-tools/databricks-connect-legacy.html

The current Databricks Connect is for Databricks Runtime 13.3 LTS and above. It is built on
Spark Connect, and it works differently from the legacy client:

- Install the `databricks-connect` version that matches your cluster's Databricks Runtime
  (for example `16.4.*` for a 16.4 LTS cluster): https://pypi.org/project/databricks-connect/
- Use the Python version that version requires, for example 3.12 for 16.4 and 3.11 for 15.4:
  https://docs.databricks.com/aws/en/dev-tools/databricks-connect/requirements
- Install it in its own Python environment. It conflicts with the `pyspark` package, so do not
  install it in the environment you use to run the mapping locally (below).
- There is no `databricks-connect configure` or `databricks-connect test`. Authenticate with a
  Databricks configuration profile, for example one created by `databricks auth login`, and
  create the session with `DatabricksSession` instead of `SparkSession`.
- A Spark Connect session has no `sparkContext` and no RDD API, and cluster settings such as
  `spark.driver.memory` and `spark.driver.extraJavaOptions` cannot be set from the client.
  Set them in the cluster configuration.

Installing:
https://docs.databricks.com/aws/en/dev-tools/databricks-connect/python/install
Migrating from the legacy client:
https://docs.databricks.com/aws/en/dev-tools/databricks-connect/python/migrate

```bash
conda create --name DatabricksConnect python=3.12
conda activate DatabricksConnect
pip install "databricks-connect==16.4.*"  # match your cluster's Databricks Runtime
```

#### Running the mapping scripts with Databricks Connect

The mapping scripts are not yet ready for the current Databricks Connect. Without `-l`, they
create their session with `SparkSession.builder.config(conf=...)` and set `spark.driver.*` and
`spark.executor.*` options, which a Databricks Connect session does not accept. Until that is
changed, run the scripts either:

- on the cluster itself, for example as a Databricks job or from a notebook, or
- locally with `-l`, as described below.

The shared library code does not use `sparkContext` or RDDs, so it does not need to change for
Databricks Connect.

### Running locally on Linux using PySpark

For small datasets the mapping process can be run locally.

#### Installing miniconda

Instructions taken from: https://waylonwalker.com/install-miniconda/

```bash
mkdir -p ~/miniconda3
wget https://repo.anaconda.com/miniconda/Miniconda3-latest-Linux-x86_64.sh -O ~/miniconda3/miniconda.sh
bash ~/miniconda3/miniconda.sh -b -u -p ~/miniconda3
rm -rf ~/miniconda3/miniconda.sh
~/miniconda3/bin/conda init bash
~/miniconda3/bin/conda init zsh
```

#### Setting up PySpark to run locally

Instructions adapted from: https://spark.apache.org/docs/latest/api/python/getting_started/install.html
and adapted to Ubuntu.

## Installing libraries

### Building a wheel to run scripts on a computer

If you have not built the wheel yet

```
pip install build
```

To build the `whl` file

```bash
 python -m build --wheel
```

To install the wheel file to run the scripts:

```bash
cd ./dist/
pip install preparedsource2ohdsi-0.1.0-py3-none-any.whl
```

## Running the tests

The tests use `unittest` and are addressed by module path from the repository root, with `src/`
and the repository root on `PYTHONPATH`. The only third-party module needed for these three
suites is `pypdf`, which `cda_to_prepared_source_fragments.py` imports at the top of the file.

```bash
cd PreparedSource2OHDSI
export PYTHONPATH=src:.

python -m unittest map.prepared_source.cda.test.test_cda_to_ps -v
python -m unittest map.prepared_source.cda.test.test_clean_combine -v
python -m unittest map.prepared_source.fhir.test.test_fhir_to_ps -v
```

`python -m unittest discover` does not find these tests. The directories between the repository
root and the test modules are not packages, so discovery stops at the top level and reports that
no tests ran.

`tests/test_mapping_utilities.py` is a Spark test. It needs `pyspark` and a JDK that the installed
Spark version supports, and it reads `gender_mappings.csv` relative to the working directory, so
run it from `tests/`:

```bash
cd tests
export PYTHONPATH=../src:..
python -m unittest test_mapping_utilities
```
