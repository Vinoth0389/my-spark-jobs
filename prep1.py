from pyspark.sql import SparkSession
from pyspark.sql import functions as F , Window

spark=SparkSession.builder.appName("cust_order").getOrCreate()

sample_customer=([
    ("1","VINOTHSHANKAr","vinoth@example.com","2025-01-07"),
    ("2","VIsHNu","vishnu@gmeil.com","2025-02-07"),
    ("3","MITHun","Mithun@yhooo.com","2025-03-07"),
    ("4","RaM","","2025-04-07")
])

sample_order=([
     ("101","1","123.45","2025-05-07"),
     ("102","1","222.45","2025-05-07"),
     ("103","2","333.45","2025-06-07"),
     ("104","2","444.45","2025-06-07"),
     ("105","3","555.45","2025-07-07"),
     ("106","4","666.45","2025-07-07"),
     ("107","3","777.45","2025-08-07"),
     ("108","4","321.45","2025-08-07")
])

col_cust=["cust_id","name","email","signup_dt"]

col_order=["order_id","cust_id","amount","order_ts"]

df_cust=spark.createDataFrame(sample_customer,col_cust)

df_cust.show()

df_order=spark.createDataFrame(sample_order,col_order)

df_order.show()

cust_parse=df_cust.select(
F.col("cust_id"),
F.initcap(F.trim(F.col("name"))).alias("Name"),
F.coalesce(F.col("email"),F.lit("unknown")).alias("domain"),
F.to_date(F.col("signup_dt")),
).withColumn("Status",F.lit("Active"))

cust_parse.show()

order_parse=df_order.select(
    F.col("order_id"),
    F.col("cust_id"),
    F.col("amount"),
    F.to_timestamp(F.col("order_ts")).alias("order_ts")
).withColumn("order_month",F.date_format("order_ts","yyyy-MM"))

order_parse.show()

fact=order_parse.join(cust_parse,on="cust_id",how="left")

fact.show()

by_cust=(
    
    fact.groupBy("cust_id","name").agg(
    F.count("*").alias("order_qty"),
    F.sum("amount").alias("sum"),
    F.avg("amount").alias("average")
).filter(F.col("average")>100)
)

print("by customer")
by_cust.show()

by_order=(
    fact.groupBy("order_month").agg(
        F.sum("amount").alias("revenue"),
        F.countDistinct("cust_id").alias("Active_Customers"),
    ).orderBy(F.col("order_month").desc())
)

print("by order")
by_order.show()

w=Window.partitionBy(F.col("order_month")).orderBy(F.col("amount").desc())
ranked=fact.select(
    F.col("cust_id"),
    F.col("name"),
    F.col("amount"),
    F.col("order_month")
).withColumn("rank",F.row_number().over(w))\
.filter(F.col("rank")>1)

ranked.show()

by_cust.coalesce(1).write.mode("overwrite").json("/home/poornivinoth/out/by_cust")
by_order.repartition(2).write.mode("append").csv("/home/poornivinoth/out/by_order/",header=True)
by_order.coalesce(1).write.mode("append").csv("/home/poornivinoth/out/by_order/",header=True)
spark.stop()