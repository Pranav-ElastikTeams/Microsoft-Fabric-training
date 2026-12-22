# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "94cfb3b3-7250-4e28-818d-2fa589e75dfa",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "64b36f52-8cad-42e5-a500-e1e5a864e5e0",
# META       "known_lakehouses": [
# META         {
# META           "id": "94cfb3b3-7250-4e28-818d-2fa589e75dfa"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Gold reads from the SILVER lakehouse through its OneLake path and writes to THIS notebook's
# default lakehouse (lh_gold).
WORKSPACE = notebookutils.runtime.context['currentWorkspaceName']

def silver(table_name):
    path = f'abfss://{WORKSPACE}@onelake.dfs.fabric.microsoft.com/lh_silver.Lakehouse/Tables/dbo/{table_name}'
    return spark.read.format('delta').load(path)

def save_gold(df, table_name):
    (df.write.mode('overwrite').format('delta').option('overwriteSchema', 'true')
       .saveAsTable(table_name))   # lands in lh_gold
    n = spark.table(table_name).count()
    print(f'lh_gold: {table_name:24s} {n:>7,} rows')

def date_key(col_name):
    """2025-03-15 -> 20250315 (an easy, sortable key for the date table)."""
    return F.date_format(F.col(col_name), 'yyyyMMdd').cast('int')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_member = (silver('members')
    .withColumn('member_key', F.row_number().over(Window.orderBy('member_id')).cast('int'))
    .select('member_key', 'member_id',
            F.concat_ws(' ', 'first_name', 'last_name').alias('full_name'),
            'email', 'city', 'join_date',
            F.year('join_date').alias('join_year'),
            'membership_type', 'member_status'))
save_gold(dim_member, 'dim_member')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_event = (silver('events')
    .withColumn('event_key', F.row_number().over(Window.orderBy('event_id')).cast('int'))
    .select('event_key', 'event_id', 'event_name', 'event_type', 'event_date', 'location', 'member_price'))
save_gold(dim_event, 'dim_event')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_date = (spark.sql("SELECT explode(sequence(to_date('2019-01-01'), to_date('2026-12-31'), interval 1 day)) AS date")
    .select(
        date_key('date').alias('date_key'),
        'date',
        F.year('date').alias('year'),
        F.quarter('date').alias('quarter'),
        F.month('date').alias('month_number'),
        F.date_format('date', 'MMMM').alias('month_name'),
        F.date_format('date', 'yyyy-MM').alias('year_month'),
        F.date_format('date', 'EEEE').alias('day_name'),
        F.dayofweek('date').isin(1, 7).alias('is_weekend')))
save_gold(dim_date, 'dim_date')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fact_event_registration = (silver('registrations')
    .filter(F.col('status') != 'Cancelled')                       # business rule: cancelled = not a registration
    .join(dim_member.select('member_id', 'member_key'), 'member_id')
    .join(dim_event.select('event_id', 'event_key'), 'event_id')
    .select('registration_id', 'member_key', 'event_key',
            date_key('registration_date').alias('date_key'),
            F.col('status').alias('registration_status'),
            F.when(F.col('status') == 'Attended', 1).otherwise(0).alias('attended_flag'),
            'amount_paid'))
save_gold(fact_event_registration, 'fact_event_registration')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fact_dues_payment = (silver('dues_payments')
    .join(dim_member.select('member_id', 'member_key'), 'member_id')
    .select('payment_id', 'member_key',
            date_key('payment_date').alias('date_key'),
            'payment_type', 'payment_method', 'amount'))
save_gold(fact_dues_payment, 'fact_dues_payment')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

reg_stats = (fact_event_registration.groupBy('member_key')
    .agg(F.count('registration_id').alias('events_registered'),
         F.sum('attended_flag').alias('events_attended'),
         F.sum('amount_paid').alias('event_spend')))

dues_stats = (fact_dues_payment.groupBy('member_key')
    .agg(F.sum('amount').alias('total_dues_paid'),
         F.count('payment_id').alias('dues_payments')))

member_engagement = (dim_member.select('member_key')
    .join(reg_stats, 'member_key', 'left')
    .join(dues_stats, 'member_key', 'left')
    .fillna(0)
    .withColumn('engagement_tier',
        F.when(F.col('events_attended') >= 4, 'High')
         .when(F.col('events_attended') >= 2, 'Medium')
         .when(F.col('events_attended') >= 1, 'Low')
         .otherwise('Inactive')))
save_gold(member_engagement, 'member_engagement')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.sql("""
    SELECT d.year,
           COUNT(*)                       AS payments,
           ROUND(SUM(f.amount), 0)        AS dues_revenue
    FROM   fact_dues_payment f
    JOIN   dim_date d ON f.date_key = d.date_key
    GROUP  BY d.year
    ORDER  BY d.year
"""))

display(spark.sql("""
    SELECT e.event_type,
           COUNT(*)                                   AS registrations,
           ROUND(100.0 * SUM(f.attended_flag) / COUNT(*), 1) AS attendance_rate_pct
    FROM   fact_event_registration f
    JOIN   dim_event e ON f.event_key = e.event_key
    GROUP  BY e.event_type
    ORDER  BY registrations DESC
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
