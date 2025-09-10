import sys
from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json
from pyspark.ml import PipelineModel
from pyspark.sql.types import StructField, StructType, StringType, FloatType

emission_schema = StructType([
        StructField("timestep_time", FloatType(),False),
        StructField("vehicle_co", FloatType(),False),
        StructField("vehicle_co2", FloatType(),False),
        StructField("vehicle_hc", FloatType(),False),
        StructField("vehicle_nox", FloatType(),False),
        StructField("vehicle_pmx", FloatType(),False),
        StructField("vehicle_angle", FloatType(),False),
        StructField("vehicle_eclass", StringType(),False),
        StructField("vehicle_electricity", FloatType(),False),
        StructField("vehicle_id", StringType(),False),
        StructField("vehicle_lane", StringType(),False),
        StructField("vehicle_fuel", FloatType(),False),
        StructField("vehicle_noise", FloatType(),False),
        StructField("vehicle_pos", FloatType(),False),
        StructField("vehicle_route", StringType(),False),
        StructField("vehicle_speed", FloatType(),False),
        StructField("vehicle_type", StringType(),False),
        StructField("vehicle_waiting", FloatType(),False),
        StructField("vehicle_zone", StringType(),False),
        StructField("vehicle_x", FloatType(),False),
        StructField("vehicle_y", FloatType(),False)
    ])

fcd_schema = StructType([
        StructField("timestep_time", FloatType(), False),
        StructField("vehicle_angle", FloatType(), False),
        StructField("vehicle_id", StringType(), False),
        StructField("vehicle_lane", StringType(), False),
        StructField("vehicle_pos", FloatType(), False),
        StructField("vehicle_speed", FloatType(), False),
        StructField("vehicle_type", StringType(), False),
        StructField("vehicle_x", FloatType(), False),
        StructField("vehicle_y", FloatType(), False)
    ])


emission_topic = "novisad-emission"
fcd_topic = "novisad-fcd"
kafka_bootstrap_servers =  "kafka:9092"

if __name__ == "__main__":

    args = sys.argv
    print(args)


    trainig_time = int(args[1])
    time_period_size = trainig_time*60
    time_period_num = int(args[2])

    conf = SparkConf()
    conf.set("spark.cores.max", "6")
    conf.set("spark.sql.streaming.stateStore.stateSchemaCheck", "false")
    conf.set("spark.sql.streaming.cleanup.policy", "delete")

    spark = SparkSession.builder.config(conf=conf).appName("SparkStreamingPredictions").getOrCreate()  
    spark.sparkContext.setLogLevel("ERROR")

    kmeans_pipelines = dict()
    for i in range(0, time_period_num):
        kmeans_pipelines[i] = PipelineModel.load(f'hdfs://namenode:9000/models/k_means/model_{i}')

    lreg_pipeline = PipelineModel.load("hdfs://namenode:9000/models/lregmodel")

    dfEmission = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("subscribe", emission_topic) \
        .load()
    
    dfEmission.printSchema()
    
    dfFcd = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("subscribe", fcd_topic) \
        .load()
    
    dfFcd.printSchema()

    dfEmission = dfEmission.selectExpr("timestamp as event_time", "CAST(value AS STRING)", "CAST(offset as int)")
    dfEmission = dfEmission.withColumn("value", from_json(dfEmission["value"], schema=emission_schema))
    dfEmission = dfEmission.selectExpr(
        "event_time",
        "value.timestep_time as timestamp",
        "value.vehicle_id as vehicle_id",
        "value.vehicle_fuel as vehicle_fuel",
        "value.vehicle_speed as vehicle_speed",
        "value.vehicle_noise as vehicle_noise",
        "value.vehicle_pmx as vehicle_pmx",
        "value.vehicle_x as vehicle_x",
        "value.vehicle_y as vehicle_y",
    )

    dfFcd = dfFcd.selectExpr("timestamp as event_time", "CAST(value AS STRING)", "CAST(offset as int)")
    dfFcd = dfFcd.withColumn("value", from_json(dfFcd["value"], schema=fcd_schema))
    dfFcd = dfFcd.selectExpr(
        "event_time",
        "value.vehicle_id as vehicle_id",
        "value.timestep_time as timestamp",
        "value.vehicle_x as vehicle_x",
        "value.vehicle_y as vehicle_y",
    )

    dfFcd = dfFcd.withColumn("time_period",(dfFcd["timestamp"] / time_period_size).cast("int"))

    for i in range(0, time_period_num):     
        df_time_period = dfFcd.filter(dfFcd["time_period"] == i)
        
        cluster_predictions = kmeans_pipelines[i].transform(df_time_period)
        cluster_predictions = cluster_predictions.select(["event_time", "time_period", "vehicle_id","vehicle_x", "vehicle_y", "cluster_prediction"])
             
        query_cluster = cluster_predictions \
            .writeStream \
            .format("csv") \
            .option("path", f"hdfs://namenode:9000/results/cluster_predictions/section_{i}") \
            .option("checkpointLocation", f"hdfs://namenode:9000/checkpoint/section_{i}") \
            .outputMode("append") \
            .queryName(f"Cluster Predicions Section {i}")\
            .start()
    
    emission_predictions = lreg_pipeline.transform(dfEmission)
    emission_predictions = emission_predictions.select(["event_time", "vehicle_id", "vehicle_x", "vehicle_y", "vehicle_fuel", "vehicle_speed", "vehicle_noise", "vehicle_pmx", "emission_prediction"])

    query_emission = emission_predictions \
        .writeStream \
        .format("csv") \
        .option("path", "hdfs://namenode:9000/results/emission_predictions") \
        .option("checkpointLocation","hdfs://namenode:9000/checkpoint/lreg") \
        .outputMode("append") \
        .queryName("PMx Emission Prediction") \
        .start()

    query_cluster.awaitTermination()
    query_emission.awaitTermination()

    spark.stop()