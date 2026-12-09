# 1. Identify subscribers who experienced more than 10 dropped sessions in a month.

df = pd_sessions.groupby(["subscriber_id", month(col = "session_start_time")]) \
                .where(count(col="session_start_time") > 10)
                
                # [['session_id', 'subscriber_id', 'session_start_time', 'session_drop_flag' ]] 

// Above Wrong 

df = pd_sessions.copy()
df["session_month"] = df["session_start_time"].dt.strftime("%Y-%m")
df = df[df["session_drop_flag"] == True]
df = df.groupby(["subscriber_id", "session_month"])["session_drop_flag"].count() 
df = df.reset_index(name="session_count")
df = df[df["session_count"] > 10]
df.head()

1. .dt.strftime("%Y-%m")
2. df = df.reset_index(name="session_count")


# 2. Calculate the average session duration and dropped-session percentage for roaming versus non-roaming

df = pd.merge(pd_sessions[["session_id", "subscriber_id", "session_start_time", "session_end_time", "session_drop_flag"]],
              pd_profile[["subscriber_id", "roaming_flag"]],
              how='inner',
              on="subscriber_id"
              )
df["session_duration(min)"] = (df["session_end_time"] - df["session_start_time"]).dt.total_seconds() // 60

df = df.groupby("roaming_flag").agg(
      average_duration = ("session_duration(min)", "mean"),
      drop_count = ("session_drop_flag", "sum"),
      total_count = ("session_id", "count")
      ).reset_index()

df["drop_percentage"] = (df["drop_count"] / df["total_count"] * 100).round(2)
df["average_duration"] = df["average_duration"].round(2)

df

1.  pd.merge()
2.  .reset_index()

















