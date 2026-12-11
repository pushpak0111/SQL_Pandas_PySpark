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

# 3. Find subscribers who have made at least 3 failed recharge attempts but have no successful recharge in the last 30 days.

df = spark_interactions.select(["subscriber_id", "interaction_timestamp", "recharge_status"]) \
                       .withColumn("DAY_DIFF", date_diff(curdate(), "interaction_timestamp")) \
                       .withColumn("is_failed", col("recharge_status") == "Failed") \
                       .withColumn("is_success", col("recharge_status") == "Successful") \
                       .filter(col("DAY_DIFF").between(0,30))

df = df.groupBy("subscriber_id") \
       .agg(
            sum(col("is_failed").cast("int")).alias("fail_count"),
            sum(col("is_success").cast("int")).alias("success_count")
           ) \
       .where((col("fail_count") >= 3) & (col("success_count") == 0))
df.show()

1. date_diff(curdate(), "interaction_timestamp")
2. .cast("int")
3. .between(0,30)

# 4. Calculate the percentage of successful recharge attempts for each subscriber and rank subscribers within each telecom circle.

from pyspark.sql import functions as F
from pyspark.sql.functions import col
from pyspark.sql.window import Window
df = spark_profile.join(spark_interactions, on="subscriber_id") \
                  .select("subscriber_id", "circle_code", "interaction_type", "recharge_status") \
                  .filter(col("interaction_type") == "Recharge") \
                  .withColumn("is_recharge_successful", col("recharge_status") == "Successful") \
                  .withColumn("is_recharge_failed", col("recharge_status") == "Failed") \
                  .groupBy("subscriber_id", "circle_code") \
                  .agg(
                      sum(col("is_recharge_successful").cast("int")).alias("success_recharge_count"),
                      sum(col("is_recharge_failed").cast("int")).alias("fail_recharge_cound"),
                      count(col("recharge_status")).alias("total_recharge_count")
                  )\
                  .withColumn("success_percentage", round((col("success_recharge_count") / col("total_recharge_count")) * 100, 2))           

window = Window.partitionBy("circle_code") \
               .orderBy(F.col("success_percentage").desc())

df = df.withColumn("Rank", F.rank().over(window))

df.show()

1. window = Window.partitionBy("circle_code").orderBy(F.col("success_percentage").desc())
2. df = df.withColumn("Rank", F.rank().over(window))