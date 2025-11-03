from pyspark.sql import SparkSession
from pyspark.sql.functions import split,from_json, col, concat, lit, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, FloatType
from pyspark.ml import PipelineModel
from pyspark.ml.feature import VectorAssembler

solar_schema = StructType([
    StructField("Year", StringType(), True),
    StructField("Month", StringType(), True),
    StructField("Day", StringType(), True),
    StructField("Hour", StringType(), True),
    StructField("Minute", StringType(), True),
    StructField("Temperature", StringType(), True), 
    StructField("DHI", StringType(), True),
    StructField("DNI", StringType(), True),
    StructField("GHI", StringType(), True),
    StructField("Solar Zenith Angle", StringType(), True),
    StructField("Wind Speed", StringType(), True),
    StructField("Wind Direction", StringType(), True),
    StructField("Dew Point", StringType(), True),
    StructField("source_file", StringType(), True),
])


MODEL_PATH = "/tmp/solar_gbt_model"
OUTPUT_DIR = "/tmp/output/predictedGHI"


if __name__ == "__main__":
    
    spark = (SparkSession
             .builder
             .appName("SolarEnergyPrediction") 
             .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0")
             .getOrCreate())

    spark.sparkContext.setLogLevel("WARN") 
    print("INFO: Spark Sesija kreirana. Pratite output za 'Batch: X' tabele.")


    #loading ml model 
    try:
            loaded_model = PipelineModel.load(MODEL_PATH)
            print(f"INFO: ML model uspešno učitan sa putanje: {MODEL_PATH}")
    except Exception as e:
        print(f"FATALNA GREŠKA: Neuspešno učitavanje modela sa {MODEL_PATH}. Proverite dozvole/putanju. Detalji: {e}")
        spark.stop()
        exit()

    
    KAFKA_BROKER = "kafka:9092"
    INPUT_KAFKA_TOPIC = "solar_data_stream" 
    OUTPUT_KAFKA_TOPIC = 'output_solar_data'

    kafka_df = (spark.readStream
                .format("kafka")
                .option("kafka.bootstrap.servers", KAFKA_BROKER)
                .option("subscribe", INPUT_KAFKA_TOPIC)
                .option("startingOffsets", "latest") 
                .load())
    
    # parsiranje poruke
    value_df = (kafka_df
                .select(from_json(col("value").cast("string"), solar_schema).alias("data"))) 
    
    parsed_df = value_df.selectExpr("data.*")
    

    cast_df = (parsed_df
               .withColumn("Temperature", col("Temperature").cast(FloatType()))
               .withColumn("Wind Speed", col("Wind Speed").cast(FloatType()))
               .withColumn("DHI", col("DHI").cast(FloatType()))
               .withColumn("DNI", col("DNI").cast(FloatType()))
               .withColumn("GHI", col("GHI").cast(FloatType()))
               .withColumn("Solar Zenith Angle", col("Solar Zenith Angle").cast(FloatType()))
               .withColumn("Wind Speed", col("Wind Speed").cast(FloatType()))
               .withColumn("Wind Direction", col("Wind Direction").cast(FloatType()))
               .withColumn("Dew Point", col("Dew Point").cast(FloatType()))
              )    
    
    time_df = (cast_df
               .withColumn("event_time", 
                           concat(col("Year"), lit("-"), col("Month"), lit("-"), 
                                  col("Day"), lit(" "), col("Hour"), lit(":"), col("Minute")))
               .withColumn("event_time", 
                           to_timestamp(col("event_time"), "yyyy-M-d H:m")))
    
    coords_df = time_df.withColumn("filename_parts", split(col("source_file"), "_"))
    coords_df = (coords_df
        .withColumn("Latitude", col("filename_parts").getItem(1).cast(FloatType()))
        .withColumn("Longitude", col("filename_parts").getItem(2).cast(FloatType()))
        .drop("filename_parts")
        .drop("source_file")
    )

    final_df=coords_df.withColumn("Hour", col("Hour").cast(FloatType()))

    #call model
    prediction_df = loaded_model.transform(final_df)
    
    final_df = prediction_df.select(
        col("event_time"),
        col("prediction").alias("predicted_GHI"),
        col("Latitude"),
        col("Longitude")
    )

    query_console = (final_df.writeStream
                      .format("console")
                      .outputMode("append") 
                      .option("truncate", "false")
                      .start())

    #send results
    print(f"\nINFO: Snimanje obrađenog DataFrame-a u CSV formatu na: {OUTPUT_DIR}")

    try:
        query_csv = (final_df.writeStream 
                    .format("csv")
                    .outputMode("append") 
                    .option("header", "true")   
                    .option("path", OUTPUT_DIR) 
                    .option("checkpointLocation", "/tmp/output/checkpoint" ) 
                    .start())      

        print(f"INFO: Uspešno snimljeno u {OUTPUT_DIR}.")

    except Exception as e:
        print(f"GREŠKA PRI SNIMANJU: {e}")
    spark.streams.awaitAnyTermination()