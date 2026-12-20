from kafka import KafkaProducer
import os
from dotenv import load_dotenv
import time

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

try:
    while True:
        key = "hello"
        value = "world"

        producer.send("station_status_raw", value.encode(), key.encode())

        print(f"Produced: key={key}, value={value} into topic station_status_raw", flush=True)

        time.sleep(1)

finally:
    producer.close()
