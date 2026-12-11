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

# 3. Find subscribers who have made at least 3 failed recharge attempts but have no successful recharge in the last 30 days.

df = pd_interactions[["subscriber_id","interaction_timestamp", "recharge_status"]].copy()
df["DAY_DIFF"] = (pd.Timestamp.today().normalize() - (df["interaction_timestamp"].dt.normalize())).dt.days
df["is_failed"] = df["recharge_status"] == "Failed"
df["is_success"] = df["recharge_status"] == "Successful"
df = df[df["DAY_DIFF"].between(0, 30)]
df = df.groupby("subscriber_id").agg(
    fail_count = ("is_failed", "sum"),
    success_count = ("is_success", "sum")
).reset_index()                                                       
df = df[(df["fail_count"] >= 3) & (df["success_count"] == 0)]
df

1. df["DAY_DIFF"] = (pd.Timestamp.today().normalize() - (df["interaction_timestamp"].dt.normalize())).dt.days
2. df["is_failed"] = df["recharge_status"] == "Failed"
3. df = df[df["DAY_DIFF"].between(0, 30)]

# 4. Calculate the percentage of successful recharge attempts for each subscriber and rank subscribers within each telecom circle.

df = pd.merge(pd_profile, pd_interactions, on="subscriber_id")
df = df[["subscriber_id", "circle_code", "interaction_type", "recharge_status"]]
df = df[df["interaction_type" ] == "Recharge"]
df["is_recharge_successful"] = df["recharge_status"] == "Successful"
df["is_recharge_failed"] = df["recharge_status"] == "Failed"
df = df.groupby(["subscriber_id", "circle_code"]).agg(
     recharge_success_count = ("is_recharge_successful", "sum"),
     recharge_failed_count = ("is_recharge_failed", "sum"),
     total_recharge_count = ("recharge_status", "size") 
).reset_index()
df["success_percentage"] = (df["recharge_success_count"] / df["total_recharge_count"] * 100).round(2)
df["Rank"] = df.groupby("circle_code")["success_percentage"].rank(ascending=False, method="min")
df[["subscriber_id", "circle_code", "success_percentage", "Rank"]]

1. df = df[df["interaction_type" ] == "Recharge"] // Selecting rows with conditin
2. df["Rank"] = df.groupby("circle_code")["success_percentage"].rank(ascending=False, method="min")














