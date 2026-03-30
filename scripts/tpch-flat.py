from pyspark.sql import SparkSession
from pyspark.sql.types import *

sf=1
input_dir = f"/tmp/data/tpch/{sf}/"
output_dir = f"/tmp/data/tpch-flat/{sf}/"

spark = SparkSession.builder \
    .appName("TPC-H Flat Parquet Writer") \
    .config("spark.ui.port", "4050")  \
    .config("spark.driver.port", "7077")\
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .getOrCreate()

def read_tbl(name, schema):
    return spark.read.option("delimiter", "|").option("header", False).schema(schema).csv(f"{input_dir}/{name}.tbl")

# Schema definition
schemas = {
    "customer": StructType([
        StructField("c_custkey", LongType()),
        StructField("c_name", StringType()),
        StructField("c_address", StringType()),
        StructField("c_nationkey", IntegerType()),
        StructField("c_phone", StringType()),
        StructField("c_acctbal", DecimalType(12, 2)),
        StructField("c_mktsegment", StringType()),
        StructField("c_comment", StringType())
    ]),
    "orders": StructType([
        StructField("o_orderkey", LongType()),
        StructField("o_custkey", LongType()),
        StructField("o_orderstatus", StringType()),
        StructField("o_totalprice", DecimalType(12, 2)),
        StructField("o_orderdate", StringType()),
        StructField("o_orderpriority", StringType()),
        StructField("o_clerk", StringType()),
        StructField("o_shippriority", IntegerType()),
        StructField("o_comment", StringType())
    ]),
    "lineitem": StructType([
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
    ]),
    "region": StructType([
        StructField("r_regionkey", IntegerType()),
        StructField("r_name", StringType()),
        StructField("r_comment", StringType())
    ]),
    "nation": StructType([
        StructField("n_nationkey", IntegerType()),
        StructField("n_name", StringType()),
        StructField("n_regionkey", IntegerType()),
        StructField("n_comment", StringType())
    ]),
    "part": StructType([
        StructField("p_partkey", LongType()),
        StructField("p_name", StringType()),
        StructField("p_mfgr", StringType()),
        StructField("p_brand", StringType()),
        StructField("p_type", StringType()),
        StructField("p_size", IntegerType()),
        StructField("p_container", StringType()),
        StructField("p_retailprice", DecimalType(12, 2)),
        StructField("p_comment", StringType())
    ]),
    "partsupp": StructType([
        StructField("ps_partkey", LongType()),
        StructField("ps_suppkey", LongType()),
        StructField("ps_availqty", IntegerType()),
        StructField("ps_supplycost", DecimalType(12, 2)),
        StructField("ps_comment", StringType()),
    ]),
    "supplier": StructType([
        StructField("s_suppkey", LongType()),
        StructField("s_name", StringType()),
        StructField("s_address", StringType()),
        StructField("s_nationkey", IntegerType()),
        StructField("s_phone", StringType()),
        StructField("s_acctbal", DecimalType(12, 2)),
        StructField("s_comment", StringType())
    ])
}

# Conversion loop
for table, schema in schemas.items():
    df = read_tbl(table, schema)
    df.coalesce(1).write.mode("overwrite").parquet(f"{output_dir}/{table}")

spark.stop()
