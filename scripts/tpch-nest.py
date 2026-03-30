from pyspark.sql import SparkSession
from pyspark.sql.functions import col, collect_list, struct
from pyspark.sql.types import *

# input_dir = "/Users/yura/data/tpch"
sf=1
input_dir = f"/tmp/data/tpch/{sf}/"
# output_dir = "/Users/yura/data/tpch-nested"
output_dir = f"/tmp/data/tpch-nested/{sf}/"

spark = SparkSession.builder \
    .appName("TPC-H Nested Transformer") \
    .config("spark.driver.memory", "4g") \
    .config("spark.executor.memory", "4g") \
    .getOrCreate()
    # .config("spark.driver.extraJavaOptions", "-XX:+UseG1GC -Xmx4g -Xms4g") \
    # .config("spark.ecutor.extraJavaOptions", "-XX:+UseG1GC -Xmx4g -Xms4g") \

# --------------------
# 1. Schema definition
# --------------------
customer_schema = StructType([
    StructField("c_custkey", LongType()),
    StructField("c_name", StringType()),
    StructField("c_address", StringType()),
    StructField("c_nationkey", IntegerType()),
    StructField("c_phone", StringType()),
    StructField("c_acctbal", DecimalType(12, 2)),
    StructField("c_mktsegment", StringType()),
    StructField("c_comment", StringType())
])

orders_schema = StructType([
    StructField("o_orderkey", LongType()),
    StructField("o_custkey", LongType()),
    StructField("o_orderstatus", StringType()),
    StructField("o_totalprice", DecimalType(12, 2)),
    StructField("o_orderdate", StringType()),
    StructField("o_orderpriority", StringType()),
    StructField("o_clerk", StringType()),
    StructField("o_shippriority", IntegerType()),
    StructField("o_comment", StringType())
])

lineitem_schema = StructType([
    StructField("l_orderkey", LongType()),
    StructField("l_partkey", LongType()),
    StructField("l_suppkey", LongType()),
    StructField("l_linenumber", IntegerType()),
    StructField("l_quantity", DecimalType(12, 2)),
    StructField("l_extendedprice", DecimalType(12, 2)),
    StructField("l_discount", DecimalType(12, 2)),
    StructField("l_tax", DecimalType(12, 2)),
    StructField("l_returnflag", StringType()),
    StructField("l_linestatus", StringType()),
    StructField("l_shipdate", StringType()),
    StructField("l_commitdate", StringType()),
    StructField("l_receiptdate", StringType()),
    StructField("l_shipinstruct", StringType()),
    StructField("l_shipmode", StringType()),
    StructField("l_comment", StringType())
])

region_schema = StructType([
    StructField("r_regionkey", IntegerType()),
    StructField("r_name", StringType()),
    StructField("r_comment", StringType())
])

nation_schema = StructType([
    StructField("n_nationkey", IntegerType()),
    StructField("n_name", StringType()),
    StructField("n_regionkey", IntegerType()),
    StructField("n_comment", StringType())
])

part_schema = StructType([
    StructField("p_partkey", LongType()),
    StructField("p_name", StringType()),
    StructField("p_mfgr", StringType()),
    StructField("p_brand", StringType()),
    StructField("p_type", StringType()),
    StructField("p_size", IntegerType()),
    StructField("p_container", StringType()),
    StructField("p_retailprice", DecimalType(12, 2)),
    StructField("p_comment", StringType())
])

partsupp_schema = StructType([
    StructField("ps_partkey", LongType()),
    StructField("ps_suppkey", LongType()),
    StructField("ps_availqty", IntegerType()),
    StructField("ps_supplycost", DecimalType(12, 2)),
    StructField("ps_comment", StringType())
])

supplier_schema = StructType([
    StructField("s_suppkey", LongType()),
    StructField("s_name", StringType()),
    StructField("s_address", StringType()),
    StructField("s_nationkey", IntegerType()),
    StructField("s_phone", StringType()),
    StructField("s_acctbal", DecimalType(12, 2)),
    StructField("s_comment", StringType())
])

# --------------------
# 2. Read .tbl files
# --------------------
def read_tbl(path, schema):
    return spark.read.option("delimiter", "|").option("header", False).schema(schema).csv(path)

customer = read_tbl(f"{input_dir}/customer.tbl", customer_schema)
orders = read_tbl(f"{input_dir}/orders.tbl", orders_schema)
lineitem = read_tbl(f"{input_dir}/lineitem.tbl", lineitem_schema)
region = read_tbl(f"{input_dir}/region.tbl", region_schema)
nation = read_tbl(f"{input_dir}/nation.tbl", nation_schema)
part = read_tbl(f"{input_dir}/part.tbl", part_schema)
supplier = read_tbl(f"{input_dir}/supplier.tbl", supplier_schema)
partsupp = read_tbl(f"{input_dir}/partsupp.tbl", partsupp_schema)


# --------------------
# 3. Build nested structure
# --------------------
lineitem_struct = struct(
    "l_partkey", "l_suppkey", "l_linenumber", "l_quantity", "l_extendedprice",
    "l_discount", "l_tax", "l_returnflag", "l_linestatus", "l_shipdate",
    "l_commitdate", "l_receiptdate", "l_shipinstruct", "l_shipmode", "l_comment"
)
lineitem_grouped = lineitem.groupBy("l_orderkey").agg(
    collect_list(lineitem_struct).alias("o_lineitems")
)

orders_with_items = orders.join(lineitem_grouped, orders.o_orderkey == lineitem_grouped.l_orderkey, "left") \
    .drop("l_orderkey")

orders_struct = orders_with_items.select(
    "o_orderkey", "o_custkey", "o_orderstatus", "o_totalprice", "o_orderdate",
    "o_orderpriority", "o_clerk", "o_shippriority", "o_comment", "o_lineitems"
)

orders_grouped = orders_struct.groupBy("o_custkey").agg(
    collect_list(struct(
        "o_orderkey", "o_orderstatus", "o_totalprice", "o_orderdate",
        "o_orderpriority", "o_clerk", "o_shippriority", "o_comment", "o_lineitems"
    )).alias("c_orders")
)

customer_nested = customer.join(orders_grouped, customer.c_custkey == orders_grouped.o_custkey, "left") \
    .drop("o_custkey")

nation_struct = struct("n_nationkey", "n_name", "n_comment")
nation_grouped = nation.groupBy("n_regionkey").agg(
    collect_list(nation_struct).alias("r_nations")
)
region_nested = region.join(nation_grouped, region.r_regionkey == nation_grouped.n_regionkey, "left") \
    .drop("n_regionkey")

# partsupp_struct = struct("ps_partkey", "ps_suppkey", "ps_availqty", "ps_supplycost", "ps_comment")
partsupp_struct = struct("ps_partkey", "ps_availqty", "ps_supplycost", "ps_comment")
partsupp_grouped = partsupp.groupby("ps_suppkey").agg(
    collect_list(partsupp_struct).alias("s_partsupps"))
supplier_nested = supplier.join(partsupp_grouped, supplier.s_suppkey == partsupp_grouped.ps_suppkey, "left") \
    .drop("ps_suppkey")


# --------------------
# 4. Write as single file
# --------------------
customer_nested.coalesce(1).write.mode("overwrite").parquet(f"{output_dir}/customer")
region_nested.coalesce(1).write.mode("overwrite").parquet(f"{output_dir}/region")
part.coalesce(1).write.mode("overwrite").parquet(f"{output_dir}/part")
supplier_nested.coalesce(1).write.mode("overwrite").parquet(f"{output_dir}/supplier")

spark.stop()