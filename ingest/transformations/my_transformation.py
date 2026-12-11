from pyspark import pipelines as dp
from pyspark.sql.types import *
from pyspark.sql.functions import *

# 1. Retrieve Pipeline Configurations & Secrets
EH_NAMESPACE = "ubereventseventhub"
EH_NAME = "ubertopic"
#EH_ACCESS_KEY_NAME = spark.conf.get("eh.accessKeyName")
#SECRET_SCOPE = spark.conf.get("eh.secretsScopeName")

# Fetch the Shared Access Policy Key securely from Databricks Secrets
# EH_ACCESS_KEY_VALUE = dbutils.secrets.get(scope=SECRET_SCOPE, key=EH_ACCESS_KEY_NAME)
EH_CONN_STR = "Endpoint=sb://ubereventseventhub.servicebus.windows.net/;SharedAccessKeyName=ListenPolicy;SharedAccessKey=RPVuQDX/CSuJBRCOt940NoiywBCDkb1eE+AEhB9xzvg=;EntityPath=ubertopic"

# 2. Configure Kafka-Compatible Endpoint Options
KAFKA_OPTIONS = {
    "kafka.bootstrap.servers": f"{EH_NAMESPACE}.servicebus.windows.net:9093",
    "subscribe": EH_NAME,
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.jaas.config": (
        f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
        f'username="$ConnectionString" password="{EH_CONN_STR}";'
    ),
    "kafka.request.timeout.ms": 10000,
    "kafka.session.timeout.ms": 10000,
    "maxOffsetsPerTrigger": 10000,
    "failOnDataLoss": "true",
    "startingOffsets": "earliest",
}

@dp.table
def rides_raw_v1():
    df=spark.readStream.format('kafka').options(**KAFKA_OPTIONS).load()
    df = df.withColumn('rides',col('value').cast('String'))
    return df