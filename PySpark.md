# 1. Identify subscribers who experienced more than 10 dropped sessions in a month.

# spark_sessions.columns
from pyspark.sql.functions import col, date_format, count 
df = spark_sessions.withColumn("session_month", date_format("session_start_time", "yyyy-MM")) \
                  .filter(col("session_drop_flag") == True) \
                  .groupBy("subscriber_id","session_month") \
                  .agg(count("session_drop_flag").alias("session_count")) \
                  .where(col("session_count") > 10)\
                  .show()

1. filter(col("session_drop_flag") == True)
2. from pyspark.sql.functions import col, date_format, count 
3. agg(count("session_drop_flag").alias("session_count"))


# 2. Calculate the average session duration and dropped-session percentage for roaming versus non-roaming
df = spark_sessions.join(spark_profile, on="subscriber_id") \
                   .select(["subscriber_id", "session_id", "session_start_time", "session_end_time", "session_drop_flag", "roaming_flag"]) \
                   .withColumn("session_duration(min)", timestamp_diff("second", "session_start_time", "session_end_time" ) / 60) \
                   .groupBy("roaming_flag") \
                   .agg(
                       round(mean("session_duration(min)"), 2).alias("average_duration"),
                       sum(col("session_drop_flag").cast("int")).alias("drop_count"),
                       count("session_id").alias("total_sessions")) \
                   .withColumn("drop_percentage", round(col("drop_count") / col("total_sessions") * 100, 2))
df.show(3)