# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "c40c2ac4-5228-4cbe-ab9d-2e6f6043831f",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "64b36f52-8cad-42e5-a500-e1e5a864e5e0",
# META       "known_lakehouses": [
# META         {
# META           "id": "c40c2ac4-5228-4cbe-ab9d-2e6f6043831f"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F

# Silver reads from the BRONZE lakehouse (a different lakehouse) through its OneLake path,
# and writes to THIS notebook's default lakehouse (lh_silver).
WORKSPACE = notebookutils.runtime.context['currentWorkspaceName']

def bronze(table_name):
    path = f'abfss://{WORKSPACE}@onelake.dfs.fabric.microsoft.com/lh_bronze.Lakehouse/Tables/dbo/{table_name}'
    return spark.read.format('delta').load(path)

def parse_date(col_name):
    """Turn text like 2025-03-15 OR 15/03/2025 into a real date. Anything else becomes null."""
    c = F.trim(F.col(col_name))
    return (F.when(c.rlike(r'^\d{4}-\d{2}-\d{2}$'), F.to_date(c, 'yyyy-MM-dd'))
             .when(c.rlike(r'^\d{2}/\d{2}/\d{4}$'), F.to_date(c, 'dd/MM/yyyy')))

def standardize(col_name, mapping, default='Unknown'):
    """Map many spellings to one clean value, e.g. 'PROF' and 'professional ' -> 'Professional'."""
    key = F.lower(F.trim(F.col(col_name)))
    expr = None
    for raw_value, clean_value in mapping.items():
        expr = F.when(key == raw_value, clean_value) if expr is None else expr.when(key == raw_value, clean_value)
    return expr.otherwise(default)

def to_number(col_name):
    """Text -> decimal number; bad text becomes null instead of crashing."""
    return F.expr(f'try_cast(trim({col_name}) AS DOUBLE)')

def save_silver(df, table_name):
    (df.withColumn('_silver_loaded_at', F.current_timestamp())
       .write.mode('overwrite').format('delta').option('overwriteSchema', 'true')
       .saveAsTable(table_name))   # lands in lh_silver
    n = spark.table(table_name).count()
    print(f'lh_silver: {table_name:24s} {n:>6,} rows')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

email = F.lower(F.trim(F.col('email')))

members = (bronze('members')
    .select(
        F.upper(F.trim('member_id')).alias('member_id'),
        F.initcap(F.trim('first_name')).alias('first_name'),
        F.initcap(F.trim('last_name')).alias('last_name'),
        F.when(email.rlike(r'^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$'), email).alias('email'),   # invalid -> null
        F.initcap(F.trim('city')).alias('city'),
        parse_date('join_date').alias('join_date'),
        standardize('membership_type', {'student': 'Student', 'professional': 'Professional', 'prof': 'Professional',
                                        'corporate': 'Corporate', 'retired': 'Retired'}).alias('membership_type'),
        standardize('status', {'active': 'Active', 'lapsed': 'Lapsed'}).alias('member_status'))
    .dropDuplicates(['member_id']))                     # one row per member

save_silver(members, 'members')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

events = (bronze('events')
    .select(
        F.upper(F.trim('event_id')).alias('event_id'),
        F.trim('event_name').alias('event_name'),
        F.initcap(F.trim('event_type')).alias('event_type'),
        parse_date('event_date').alias('event_date'),
        F.trim('location').alias('location'),
        to_number('member_price').alias('member_price'))
    .dropDuplicates(['event_id']))

save_silver(events, 'events')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

regs = (bronze('registrations')
    .select(
        F.trim('registration_id').alias('registration_id'),
        F.upper(F.trim('member_id')).alias('member_id'),
        F.upper(F.trim('event_id')).alias('event_id'),
        parse_date('registration_date').alias('registration_date'),
        standardize('status', {'registered': 'Registered', 'attended': 'Attended', 'no show': 'No Show',
                               'no-show': 'No Show', 'cancelled': 'Cancelled', 'canceled': 'Cancelled'}).alias('status'),
        to_number('amount_paid').alias('amount_paid'))
    .dropDuplicates(['registration_id']))

known_members = spark.table('members').select('member_id', F.lit(True).alias('_member_ok'))
known_events = spark.table('events').select('event_id', F.lit(True).alias('_event_ok'))

checked = (regs
    .join(known_members, 'member_id', 'left')
    .join(known_events, 'event_id', 'left')
    .withColumn('reject_reason',
        F.when(F.col('member_id').isNull(), 'missing_member')
         .when(F.col('_member_ok').isNull(), 'unknown_member')
         .when(F.col('_event_ok').isNull(), 'unknown_event')
         .when(F.col('amount_paid').isNull() | (F.col('amount_paid') < 0), 'invalid_amount')
         .when(F.col('registration_date').isNull(), 'invalid_date'))
    .drop('_member_ok', '_event_ok'))

save_silver(checked.filter(F.col('reject_reason').isNull()).drop('reject_reason'), 'registrations')
save_silver(checked.filter(F.col('reject_reason').isNotNull()), 'registrations_rejected')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

pays = (bronze('dues_payments')
    .select(
        F.trim('payment_id').alias('payment_id'),
        F.upper(F.trim('member_id')).alias('member_id'),
        parse_date('payment_date').alias('payment_date'),
        standardize('payment_type', {'new join': 'New Join', 'renewal': 'Renewal'}).alias('payment_type'),
        to_number('amount').alias('amount'),
        standardize('payment_method', {'card': 'Card', 'credit card': 'Card', 'ach': 'ACH',
                                       'check': 'Check', 'cheque': 'Check'}).alias('payment_method'))
    .dropDuplicates(['payment_id']))

checked = (pays
    .join(known_members, 'member_id', 'left')
    .withColumn('reject_reason',
        F.when(F.col('member_id').isNull(), 'missing_member')
         .when(F.col('_member_ok').isNull(), 'unknown_member')
         .when(F.col('amount').isNull() | (F.col('amount') <= 0), 'invalid_amount')
         .when(F.col('payment_date').isNull(), 'invalid_date'))
    .drop('_member_ok'))

save_silver(checked.filter(F.col('reject_reason').isNull()).drop('reject_reason'), 'dues_payments')
save_silver(checked.filter(F.col('reject_reason').isNotNull()), 'dues_payments_rejected')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

report = []
for bronze_t, silver_t, rejected_t in [('members', 'members', None),
                                       ('events', 'events', None),
                                       ('registrations', 'registrations', 'registrations_rejected'),
                                       ('dues_payments', 'dues_payments', 'dues_payments_rejected')]:
    b = bronze(bronze_t).count()
    s = spark.table(silver_t).count()
    r = spark.table(rejected_t).count() if rejected_t else 0
    report.append((bronze_t, b, s, r, b - s - r))

display(spark.createDataFrame(report, ['table', 'bronze_rows', 'silver_rows', 'rejected_rows', 'duplicates_removed']))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.table('registrations_rejected').groupBy('reject_reason').count().orderBy(F.desc('count')))
display(spark.table('dues_payments_rejected').groupBy('reject_reason').count().orderBy(F.desc('count')))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
