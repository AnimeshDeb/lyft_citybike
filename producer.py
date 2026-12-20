import requests
from datetime import datetime, timezone
from kafka import KafkaProducer 
import os
from dotenv import load_dotenv
import time
import json

load_dotenv()
kp=os.getenv("KAFKA_PASSWORD")
server=os.getenv("SERVER_NAME")
sasl_protocal=os.getenv("SECURITY_PROTOCAL")
sasl_mechanism=os.getenv("SASL_MECHANISM")
sasl_username=os.getenv("SASL_PLAIN_USERNAME")

producer = KafkaProducer(
    bootstrap_servers=server,
    security_protocol=sasl_protocal,
    sasl_mechanism=sasl_mechanism,
    sasl_plain_username=sasl_username,
    sasl_plain_password=kp,
    ssl_cafile="ca.pem",
    
)

kafka_topic="station_status_raw"


#instead of now=datetime.now(), changed to datetime.now(timezone.utc).isoformat()
#so its serializable (can be converted to raw bytes)
now=datetime.now(timezone.utc).isoformat()

station_status_url = 'https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json'

station_response=requests.get(station_status_url)

if station_response.status_code ==200:
    data=station_response.json()["data"]["stations"]
    # print(data)
    #inputting into kafka topic with data that already has ingested timestamp

    for station in data:
        #better to attach ingestion timestamp to every station_id record
        station["ingestion_timestamp"]=now
        producer.send(
            topic=kafka_topic,
            #encoding the json payload data into raw bytes since kafka only accepts that data format

            key=str(station["station_id"]).encode("utf-8"),
            #under the hood kafka hashes the key (key % num_partitions) to pick a partition. Since we have 2 partitions
            #we need to provide a key value so that kafka will always choose the same partition to update for particular station_id. This means that the data for
            #station_id 1 will be stored in chronological order since it will be stored in the same partition. If we leave this parameter out then kafka will simply use
            #the two partitions as load balancers and so data for a particular station id might not be stored in complete chronological order since kafka will randomly
            #decide based on traffic which partition to use for a particular station_id.
            value=json.dumps(station).encode("utf-8"),#station is the actual data payload, this is the data that downstream systems need
        )

    #forcing all buffered messages to deliver before exiting so we don't have lost data
    producer.flush()
    producer.close()
    print(f"sent {len(data)} messages to {kafka_topic}")
else:
    print(f"error: {station_response.status_code}")
