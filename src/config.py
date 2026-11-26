import os
import sys
from pathlib import Path

# Project paths
PROJECT_ROOT = Path("D:/BigData")
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"
SAMPLE_DIR = DATA_DIR / "sample"
BENCHMARK_DIR = PROJECT_ROOT / "benchmarks" / "results"

# Configure Hadoop and Java for Windows
HADOOP_HOME = str(PROJECT_ROOT / "hadoop")
os.environ["HADOOP_HOME"] = HADOOP_HOME
os.environ["hadoop.home.dir"] = HADOOP_HOME
bin_path = str(PROJECT_ROOT / "hadoop" / "bin")
if bin_path not in os.environ.get("PATH", ""):
    os.environ["PATH"] = bin_path + ";" + os.environ.get("PATH", "")

JAVA_DEFAULT = "C:\\Program Files\\Microsoft\\jdk-17.0.21.102-hotspot"
if os.path.exists(JAVA_DEFAULT) and "JAVA_HOME" not in os.environ:
    os.environ["JAVA_HOME"] = JAVA_DEFAULT
    os.environ["PATH"] = JAVA_DEFAULT + "\\bin;" + os.environ.get("PATH", "")

# Ensure directories exist
for d in [RAW_DIR, PROCESSED_DIR, SAMPLE_DIR, BENCHMARK_DIR]:
    d.mkdir(parents=True, exist_ok=True)

# Spark config
SPARK_CONFIG = {
    "app_name": "BigData-ECommerce-Processing",
    "master": "local[*]",
    "driver_memory": "4g",
    "shuffle_partitions": 8,
}

# Data generation config
DATA_CONFIG = {
    "num_transactions": 500_000,  # Start with 500K, scale up for benchmarks
    "num_products": 10_000,
    "num_users": 50_000,
    "num_reviews": 100_000,
    "num_events": 200_000,
}

# Scale configs for benchmarks
SCALE_CONFIGS = {
    "small": {"num_transactions": 100_000},
    "medium": {"num_transactions": 500_000},
    "large": {"num_transactions": 2_000_000},
    "xlarge": {"num_transactions": 5_000_000},
}
