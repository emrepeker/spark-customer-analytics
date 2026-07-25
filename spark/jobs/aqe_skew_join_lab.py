import os 
import time

from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import (
    col,
    concat,
    length,
    lit,
    sha2,
    sum as spark_sum
)

