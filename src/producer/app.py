import os
import time
import json
import csv
from itertools import cycle
from datetime import datetime, timedelta
from kafka import KafkaProducer

KAFKA_BROKER_URL = os.environ.get('KAFKA_BROKER_URL')
KAFKA_TOPIC = os.environ.get('KAFKA_TOPIC', 'solar_data_stream')

data_directory = 'data/solardata'

if not KAFKA_BROKER_URL:
    print("FATAL: KAFKA_BROKER_URL nije definisan.")
    exit(1)

def serializer(message):
    return json.dumps(message).encode('utf-8')


try:
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER_URL],
        value_serializer=serializer
    )
    print(f"INFO: Uspešno povezan sa Kafka brokerom na {KAFKA_BROKER_URL}")
except Exception as e:
    print(f"FATAL: Greška prilikom povezivanja na Kafku: {e}")
    exit(1)


def stream_csv_data_generator(directory_path):

    csv_files = []
    for root, dirs, files in os.walk(directory_path):
        for filename in files:
            if filename.endswith('.csv'):
                file_path = os.path.join(root, filename)
                csv_files.append(file_path)

    if not csv_files:
        print(f"FATAL: Nema pronađenih CSV datoteka u direktorijumu: {directory_path}")
        return 
    
    print(f"INFO: Pronađene datoteke: {csv_files}")

    for file_path in sorted(csv_files): 
        filename = os.path.basename(file_path)
        print(f"\nINFO: Počinjem obradu datoteke: {filename}")
        try:
            with open(file_path, mode='r', newline='', encoding='utf-8') as file:
                next(file)
                next(file)

                csv_reader = csv.DictReader(file)
                for row in csv_reader:
                    row['source_file'] = filename 
                    yield row 
        except Exception as e:
            print(f"ERROR: Greška pri čitanju datoteke {filename}: {e}")
            continue 
            
    print("\nINFO: Svi CSV podaci su poslati.")


def start_streaming():
    print(f"INFO: Pokrećem streaming transakcionih događaja na temu '{KAFKA_TOPIC}'...")

    data_stream = stream_csv_data_generator(data_directory)
    total_messages_sent = 0

    try:
        for event_data in data_stream:
            
            year = event_data.get('Year', 'N/A')
            month = event_data.get('Month', 'N/A')
            day = event_data.get('Day', 'N/A')
            hour = event_data.get('Hour', 'N/A')
            
            key_str = f"{year}-{month}-{day}-{hour}"
            key = key_str.encode('utf-8')

            producer.send(
                topic=KAFKA_TOPIC,
                value=event_data,
                key=key
            )
            
            total_messages_sent += 1
            print(f"-> POSLATA poruka (br. - {total_messages_sent}): {event_data}")
            
            if total_messages_sent % 1000 == 0:
                producer.flush()
                time.sleep(0.01)
                
        producer.flush()
        print(f"\nINFO: Završeno slanje. Ukupno poslato: {total_messages_sent} poruka.")
        
    except Exception as e:
        print(f"ERROR: Neočekivana greška tokom striminga: {e}")
    finally:
        producer.close()
        print("INFO: Kafka producent zatvoren.")

if __name__ == '__main__':
    time.sleep(10)
    start_streaming()