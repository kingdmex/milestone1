from google.cloud import pubsub_v1      # pip install google-cloud-pubsub
import glob                             # for searching for json file
import json
import os

# Search the current directory for the JSON file (service account key)
# to set the GOOGLE_APPLICATION_CREDENTIALS environment variable.
files = glob.glob("*.json")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]

# Set the project_id with your project ID
project_id = "my-project-1-485707"
topic_name = "desiginTopic"           # must match producer topic
subscription_id = "desginTopic-sub"  # must exist and be attached to the topic

# create a subscriber for the project using the subscription_id
subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(project_id, subscription_id)

print(f"Listening for messages on {subscription_path}..\n")

# A callback function for handling received messages
def callback(message: pubsub_v1.subscriber.message.Message) -> None:
    try:
        # Convert bytes -> string (deserialization step 1)
        message_text = message.data.decode("utf-8")

        # Deserialize JSON string -> dictionary
        record_dict = json.loads(message_text)

        print("Consumed record values:")
        for v in record_dict.values():
            print(v)

        print("-" * 40)

        # Report successful processing
        message.ack()

    except Exception as e:
        print(f"Error processing message: {e}")
        # don't ack if you want it to retry; for now we won't ack
        # message.nack()  # optional

with subscriber:
    streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)
    try:
        streaming_pull_future.result()
    except KeyboardInterrupt:
        streaming_pull_future.cancel()
