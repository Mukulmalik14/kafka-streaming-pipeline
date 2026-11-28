from kafka import KafkaProducer
from models import ride_serializer, ride_from_row
import pandas as pd



url = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-11.parquet"
columns = ['PULocationID', 'DOLocationID', 'trip_distance', 'total_amount', 'tpep_pickup_datetime']
df = pd.read_parquet(url, columns=columns).head(1000)
df.head()




producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=ride_serializer, 
)

for _, row in df.iterrows():
    print(f"Producing ride: {row.to_dict()}")
    ride = ride_from_row(row)
    producer.send('rides_v2', value=ride)

producer.flush()
producer.close()