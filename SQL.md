# 1. Identify subscribers who experienced more than 10 dropped sessions in a month.


spark.sql("""
  WITH temp AS (
    SELECT session_id, subscriber_id, DATE_FORMAT(session_start_time, 'yyyy-MM') as session_month, session_drop_flag FROM network_sessions
  ) 
  SELECT subscriber_id, session_month, count(session_drop_flag) as session_count
  FROM temp
  WHERE session_drop_flag = True
  GROUP BY subscriber_id, session_month 
  HAVING session_count > 10;
""").show()

1. DATEFORMAT()


# 2. Calculate the average session duration and dropped-session percentage for roaming versus non-roaming

spark.sql("""
WITH temp AS (
  SELECT a.subscriber_id, 
         a.session_id, 
         TIMESTAMPDIFF(SECOND, a.session_start_time, a.session_end_time) / 60 as time_duration, 
         a.session_drop_flag,
         b.roaming_flag 
         FROM network_sessions a JOIN subscriber_profile b
         ON a.subscriber_id = b.subscriber_id
) SELECT roaming_flag, 
         ROUND(AVG(time_duration), 2) AS avg_duration, 
         ROUND((((SUM(CASE WHEN session_drop_flag = 'true' THEN 1 ELSE 0 END)) * 100) / count(*)), 2) as drop_percentage
         FROM temp 
         GROUP BY roaming_flag;
""").show()

1.  ROUND((((SUM(CASE WHEN session_drop_flag = 'true' THEN 1 ELSE 0 END)) * 100) / count(*)), 2) # Imp


# SQL
# 3. Find subscribers who have made at least 3 failed recharge attempts but have no successful recharge in the last 30 days.
spark.sql("""
    WITH Temp AS (
          SELECT subscriber_id, 
                 DATEDIFF(DAY, interaction_timestamp, CURDATE()) AS DAY_DIFF,
                 recharge_status 
          FROM subscriber_interactions
    )
    SELECT subscriber_id, COUNT(recharge_status) as fail_count from Temp
    ####### WHERE DAY_DIFF BETWEEN 0 AND 30 AND recharge_status = "Failed" AND recharge_status != "Successful"
    GROUP BY subscriber_id
    HAVING fail_count >= 3;
    """).show()

  CORRECT ONE --> 

  spark.sql("""
    WITH Temp AS (
          SELECT subscriber_id,
                 DATEDIFF(DAY, interaction_timestamp, CURDATE()) AS DAY_DIFF,
                 recharge_status
          FROM subscriber_interactions
    )
    SELECT subscriber_id,
        SUM(CASE WHEN recharge_status = "Failed" THEN 1 ELSE 0 END) as fail_count, 
        SUM(CASE WHEN recharge_status = "Successful" THEN 1 ELSE 0 END) as success_count
        FROM Temp
        WHERE DAY_DIFF BETWEEN 0 AND 30
        GROUP BY subscriber_id
        HAVING fail_count >= 3
        AND success_count = 0 ;
    """).show()

1. DATEDIFF(DAY, interaction_timestamp, CURDATE()) AS DAY_DIFF
2. SUM(CASE WHEN recharge_status = "Failed" THEN 1 ELSE 0 END) as fail_count,

