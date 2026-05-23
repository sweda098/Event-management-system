from pyspark.sql import SparkSession
from pyspark.sql.functions import upper, col
import os

# GET CURRENT FILE DIRECTORY
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# CREATE PATHS
csv_path = os.path.join(BASE_DIR, "analytics-data", "users.csv")
role_output = os.path.join(BASE_DIR, "analytics-output", "role_analysis.json")
dept_output = os.path.join(BASE_DIR, "analytics-output", "department_analysis.json")

# CREATE SPARK SESSION
spark = SparkSession.builder \
    .appName("CampusConnectAnalytics") \
    .getOrCreate()

# READ CSV
df = spark.read.csv(
    csv_path,
    header=True,
    inferSchema=True
)

# PREPROCESSING
df = df.fillna({
    "DEPARTMENT": "GENERAL"
})

df = df.withColumn(
    "DEPARTMENT",
    upper(col("DEPARTMENT"))
)

print("\n===== ALL USERS =====")
df.show()

# ROLE ANALYSIS
role_count = df.groupBy("ROLE").count()

print("\n===== ROLE ANALYSIS =====")
role_count.show()

# DEPARTMENT ANALYSIS
dept_count = df.groupBy("DEPARTMENT").count()

print("\n===== DEPARTMENT ANALYSIS =====")
dept_count.show()

# SAVE ROLE JSON
role_count.toPandas().to_json(
    role_output,
    orient="records"
)

# SAVE DEPARTMENT JSON
dept_count.toPandas().to_json(
    dept_output,
    orient="records"
)

print("\n===== SPARK ANALYTICS COMPLETED =====")

spark.stop()