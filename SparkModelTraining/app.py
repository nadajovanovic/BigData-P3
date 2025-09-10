from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.evaluation import RegressionEvaluator, ClusteringEvaluator
from pyspark.ml.regression import LinearRegression
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.tuning import ParamGridBuilder, CrossValidator
import sys


if __name__ == '__main__':

    args = sys.argv
    print(args)

    trainig_time = int(args[1])

    trainig_time_seconds = trainig_time*60

    spark = SparkSession.builder \
        .appName("ModelTraining") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    data = spark.read.option("header", "true").option("delimiter", ";").csv("hdfs://namenode:9000/input/emissions_novisad.csv", inferSchema=True)

    regression_features = ["vehicle_fuel", "vehicle_speed", "vehicle_noise"]
    
    before = data.count()
    data = data.dropna(subset=regression_features)
    after = data.count()

    print(f"Pre dropna: {before}, Posle dropna: {after}, Uklonjeno: {before - after}")
    
    # max timestep_time - 9734
    data = data.withColumn("time_section", (data["timestep_time"] / trainig_time_seconds).cast("int"))
    data.show(10)

    sections = data.select("time_section").distinct().collect()

    for section in sections:

        section = section["time_section"]
        data_filtered = data.filter(data["time_section"] == section)

        print(f"Sekcija {section}, count={data_filtered.count()}")

        if data_filtered.count() < 1000:
            print(f"Preskocena sekcija {section}, premalo redova u sekciji!")
            continue

        train, test = data_filtered.randomSplit(weights=[0.8, 0.2], seed=42)

        fcd_features = ["vehicle_x", "vehicle_y"]
    
        kmeans_assembler = VectorAssembler(inputCols=fcd_features, outputCol="fcd_features")
    
        kmeans = KMeans(seed=42, featuresCol="fcd_features", predictionCol="cluster_prediction")
        kmeans_pipeline = Pipeline(stages=[kmeans_assembler, kmeans])
        param_grid_kmeans = ParamGridBuilder() \
            .addGrid(kmeans.k, [4, 5, 6, 7, 8]) \
            .build()

        kmeans_evaluator = ClusteringEvaluator(predictionCol="cluster_prediction", featuresCol="fcd_features", metricName="silhouette")

        kmeans_cv = CrossValidator(estimator=kmeans_pipeline, \
                                estimatorParamMaps=param_grid_kmeans, \
                                evaluator=kmeans_evaluator, \
                                numFolds=3)

        kmeans_model = kmeans_cv.fit(train)
        kmeans_predictions = kmeans_model.bestModel.transform(test)

        silhouette_score = kmeans_evaluator.evaluate(kmeans_predictions)
        print(f"Best K-Means Silhouette Score: {silhouette_score}")

        kmeans_model.bestModel.write().overwrite().save(f'hdfs://namenode:9000/models/k_means/model_{section}')


    train, test = data.randomSplit(weights=[0.8, 0.2], seed=42)

    regression_assembler = VectorAssembler(inputCols=regression_features, outputCol="regression_features")

    lr = LinearRegression(featuresCol="regression_features", labelCol="vehicle_PMx", predictionCol="emission_prediction", standardization=True)

    lr_pipeline = Pipeline(stages=[regression_assembler, lr])

    param_grid_lr = ParamGridBuilder() \
        .addGrid(lr.regParam, [0.1, 0.01, 0.001]) \
        .addGrid(lr.elasticNetParam, [0.0, 0.5, 1.0]) \
        .build()

    lr_evaluator = RegressionEvaluator(labelCol="vehicle_PMx", predictionCol="emission_prediction", metricName="rmse")

    lr_cv = CrossValidator(estimator=lr_pipeline, \
                           estimatorParamMaps=param_grid_lr, \
                           evaluator=lr_evaluator, \
                           numFolds=3)

    print("Treniranje modela rlinearne regresije!")

    lr_model = lr_cv.fit(train)
    lr_predictions = lr_model.bestModel.transform(test)

    rmse_score = lr_evaluator.evaluate(lr_predictions)
    print(f"Best Linear Regression RMSE: {rmse_score}")
    
    lr_model.bestModel.write().overwrite().save("hdfs://namenode:9000/models/lregmodel")

    spark.stop()
