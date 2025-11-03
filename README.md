# Big Data Stream Analysis - Solar data

This project demonstrates a basic **real-time stream processing pipeline** using **Kafka** for message brokering and **Apache Spark** for data processing and analysis. Data is streamed from a local CSV files, row-by-row, into a Kafka topic and then consumed by a Spark application.

This project demonstrates a **real-time stream processing pipeline** using **Kafka** for message brokering and **Apache Spark** for data processing and analysis. The pipeline reads data from local CSV files, row-by-row, into a Kafka topic. A Spark application then **trains a machine learning model** on incoming solar data and **predicts GHI values** in real time. Predictions are visualized on a map using **Folium**, with markers clustered and colored based on predicted GHI values.

## 1️⃣ Start Docker containers
```powershell
docker-compose -p big_data_stream_ml_analytics up
docker-compose -p big_data_stream_ml_analytics up visualization --build


## 1️⃣ Start Docker containers
```powershell
	 docker-compose -p big_data_stream_ml_analytics up
	 docker-compose -p big_data_stream_ml_analytics up visualization --build
```

## 2️⃣ Running the Spark ML Application

```powershell
  docker exec -it big_data_stream_ml_analytics-spark-1 /opt/bitnami/spark/bin/spark-submit /scripts/mlapp.py 
```

## 3️⃣ Running the Spark Streaming Application

```powershell
  docker exec -it big_data_stream_ml_analytics-spark-1  /opt/bitnami/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 /scripts/ssapp.py 
```

## 4️⃣ Visualization

``` powershell
    docker cp visualization:/tmp/output/ghi_6_clustered_colored.html ./visualization/output/coordinates_map_6.html
```