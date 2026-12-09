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

