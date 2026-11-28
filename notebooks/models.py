
from dataclasses import dataclass
import dataclasses
import json
from kafka.serializer import Deserializer


@dataclass
class Ride:
    PULocationID: int
    DOLocationID: int
    trip_distance: float
    total_amount: float
    tpep_pickup_datetime: int


def ride_from_row(row):
    return Ride(
        PULocationID=int(row['PULocationID']),
        DOLocationID=int(row['DOLocationID']),
        trip_distance=float(row['trip_distance']),
        total_amount=float(row['total_amount']),
        tpep_pickup_datetime=int(
            row['tpep_pickup_datetime'].timestamp() * 1000
        ),
    )


def ride_serializer(data):
    ride_dict = dataclasses.asdict(data)
    return json.dumps(ride_dict).encode('utf-8')


class RideDeserializer(Deserializer):

    def deserialize(self, topic, data):
        if data is None:
            return None

        ride_dict = json.loads(data.decode('utf-8'))

        # Handle old field names
        if 'PuLocationID' in ride_dict:
            ride_dict['PULocationID'] = ride_dict.pop('PuLocationID')

        if 'DoLocationID' in ride_dict:
            ride_dict['DOLocationID'] = ride_dict.pop('DoLocationID')

        return Ride(**ride_dict)
