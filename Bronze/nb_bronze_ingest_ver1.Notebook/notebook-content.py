# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "f997e27f-05c4-45dc-a105-3ef631a1af4d",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "64b36f52-8cad-42e5-a500-e1e5a864e5e0",
# META       "known_lakehouses": [
# META         {
# META           "id": "f997e27f-05c4-45dc-a105-3ef631a1af4d"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Each layer has its own lakehouse. This notebook must have lh_bronze as its default lakehouse.
ctx = notebookutils.runtime.context
print('Workspace:        ', ctx.get('currentWorkspaceName'))
print('Default lakehouse:', ctx.get('defaultLakehouseName'), '  <- this should say lh_bronze')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

def ingest_to_bronze(file_name, table_name):
    """Read a CSV exactly as it arrived (every column as text) and save it as a Delta table."""
    df = (spark.read
          .format('csv')
          .option('header', True)
          .option('inferSchema', False)        # keep everything as text: bronze does not 'fix' anything
          .load(f'Files/landing/{file_name}'))

    df = (df.withColumn('_ingested_at', F.current_timestamp())      # when did we load it?
            .withColumn('_source_file', F.input_file_name()))        # which file did it come from?

    (df.write
       .mode('overwrite')                      # safe to re-run: the table is rebuilt each time
       .format('delta')
       .option('overwriteSchema', 'true')
       .saveAsTable(table_name))   # lands in lh_bronze, table name only

    n = spark.table(table_name).count()
    print(f'lh_bronze: {table_name:15s} {n:>6,} rows')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

ingest_to_bronze('members.csv',       'members')
ingest_to_bronze('events.csv',        'events')
ingest_to_bronze('registrations.csv', 'registrations')
ingest_to_bronze('dues_payments.csv', 'dues_payments')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
