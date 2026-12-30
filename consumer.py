import json
import os
import time
from dotenv import load_dotenv
from kafka import KafkaConsumer
from supabase import create_client, Client

#data shape in kafka

###
# partition 0: 
#    offset | station_id (key)  |     { station_id:xyz, ...  }(value)
#           {   }
#           ...
# partition 1:
#...
#  ###


#initializing variables
load_dotenv()

#connecting to supabase db

supabase: Client = create_client(

    os.environ["SUPABASE_PROJECT_URL"],
    os.environ["SUPABASE_SECRET_KEY"],
)

#pipeline settings we can adjust later if needed

TOPIC="station_status_raw"
TABLE_NAME="Raw Data"
BATCH_SIZE = 100
FLUSH_INTERVAL_SEC = 5.0 #how long we wait before emptying pyton temporary batch list into supabase

kp=os.getenv("KAFKA_PASSWORD")
server=os.getenv("SERVER_NAME")
sasl_protocal=os.getenv("SECURITY_PROTOCAL")
sasl_mechanism=os.getenv("SASL_MECHANISM")
sasl_username=os.getenv("SASL_PLAIN_USERNAME")

#connecting to kafka

consumer=KafkaConsumer(
        TOPIC,
        group_id="supabase-citibike-reader-supabase",
        auto_offset_reset="earliest", #if the group_id never read from topic, it starts from beginning offset 0
        enable_auto_commit=False,# making sure kafka marks messages as finished after supabase finishes processing
        bootstrap_servers=server,
        security_protocol=sasl_protocal,
        sasl_mechanism=sasl_mechanism,
        sasl_plain_username=sasl_username,
        sasl_plain_password=kp,
        ssl_cafile="ca.pem",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")), #decoding bytes into python dict
        consumer_timeout_ms=10000
)

#our columns in db that exist
ALLOWED_COLUMNS={
"station_id",
"num_bikes_available",
"num_bikes_disabled",
"num_docks_available",
"num_docks_disabled",
"is_installed",
"is_renting",
"is_returning",
"last_reported",
"vehicle_types_available",
"num_ebikes_available",
"num_scooters_available",
"num_unscooters_available",
"ingestion_timestamp"
}

#if lyft returns any columns we didnt account for supabase rejects it
def clean_record(raw:dict)->dict:
    return {k:v for k, v in raw.items() if k in ALLOWED_COLUMNS}

#ensuring that if batch doesnt exist (we dont get any data) we dont send anything to supabase
#otherwise we insert all batched data into supabase. If same station_id AND timestamp is already in db then
#we update them instead of adding duplicate value
#after writing data finishes then the offset is committed to kafka
def flush_to_supabase(batch: list[dict])->None:
    if not batch:
        return
    supabase.table(TABLE_NAME).upsert(
        #in db the constraint is named raw_data_station_ingestion_unique
        batch, on_conflict="station_id,ingestion_timestamp"
    ).execute()

    consumer.commit()
    print(f"Flushed {len(batch)} rows to supabase and committed offsets.")


def main():
    batch=[]
    last_flush=time.time()

    print(f"Listening to '{TOPIC}'...")

    try:
        while True:
            #checking for up to 100 msgs

            records=consumer.poll(timeout_ms=1000, max_records=BATCH_SIZE)
            if not records:
                break#queue empty so exit loop, prevents endless loop in workflow run
            #unpacking and cleaning message. making sure that we are only going to ingest columns into db
            #that we have in db and reject any other incoming columns

            #messages are the partitions
            #msg is each individual record (relating to each offset) in each partition
            #msg.value is the dictionary for the associated key in each msg (indiviual record)
            #we pass entire dictionary into clean_record 
            for messages in records.values():
                for msg in messages:
                    batch.append(clean_record(msg.value))

            #checking if batch is full or 5 seconds have passed

            elapsed=time.time()-last_flush 
            if len(batch)>=BATCH_SIZE or (batch and elapsed>=FLUSH_INTERVAL_SEC):
                try:
                    flush_to_supabase(batch)
                    batch.clear()
                    last_flush=time.time()
                except Exception as e:

                    print(f"Supabase write failed, retrying in 2s: {e}")
                    time.sleep(2)
    except KeyboardInterrupt:
        print("Stopping consumer...")
    finally:

        #saving any leftover messages before shtting down
        if batch:
            flush_to_supabase(batch)
        consumer.close()
if __name__=="__main__":
    main()