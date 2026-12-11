import os
import sys
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.common.typeinfo import Types

def simple_word_count():
    # 1. Set up the execution environment
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)  # Keep it simple for the demo

    # 2. Define the Source (Hardcoded data instead of Socket)
    # This simulates a stream of data coming in
    print("Generating data...")
    data = [
        "apple banana apple",
        "flink is cool",
        "flink is fast",
        "apple is red"
    ]
    
    # Create a stream from the list
    # In production, line 20 would be env.from_source(KafkaSource...)
    ds = env.from_collection(data)

    # 3. Define the Transformations
    # We remove the windowing for a second to ensure basic logic works first,
    # then we can add it back if needed. This is a pure streaming map/reduce.
    counts = ds \
        .flat_map(lambda s: s.lower().split(), output_type=Types.STRING()) \
        .map(lambda i: (i, 1), output_type=Types.TUPLE([Types.STRING(), Types.INT()])) \
        .key_by(lambda i: i[0]) \
        .sum(1)

    # 4. Define the Sink
    counts.print()

    # 5. Execute
    env.execute("Flink 101 Simple WordCount")

if __name__ == '__main__':
    simple_word_count()