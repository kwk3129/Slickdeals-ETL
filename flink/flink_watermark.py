from pyflink.common.time import Time
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.common.typeinfo import Types
from pyflink.datastream.window import TumblingEventTimeWindows

class MyTimestampAssigner:
    """ Tells Flink which field in the JSON is the 'Event Time' """
    def extract_timestamp(self, value, record_timestamp):
        # Assuming your data looks like: {"user": "Alice", "action": "click", "event_time": 1678886000000}
        return value[2]  # Return the millisecond timestamp from your data object

def production_event_time_job():
    env = StreamExecutionEnvironment.get_execution_environment()
    
    # 1. Define the Watermark Strategy
    # "BoundedOutOfOrderness" is the standard production strategy.
    # It says: "We will tolerate data being up to 5 seconds late."
    watermark_strategy = WatermarkStrategy \
        .for_bounded_out_of_orderness(Duration.of_seconds(5)) \
        .with_timestamp_assigner(MyTimestampAssigner())

    # 2. Apply it to the Source
    # (Assuming 'stream' is your source from Kafka/Collection)
    # This is where the magic happens. Flink now tracks "Event Time", not System Time.
    stream_with_timestamps = raw_stream.assign_timestamps_and_watermarks(watermark_strategy)

    # 3. Use EventTimeWindows (Not ProcessingTime)
    counts = stream_with_timestamps \
        .key_by(lambda x: x[0]) \
        .window(TumblingEventTimeWindows.of(Time.seconds(10))) \
        .reduce(lambda a, b: (a[0], a[1] + b[1])) # Simple Sum
    
    counts.print()
    env.execute()

if __name__ == '__main__':
    production_event_time_job()