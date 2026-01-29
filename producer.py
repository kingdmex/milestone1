from google.cloud import pubsub_v1      # pip install google-cloud-pubsub
import glob                             # for searching for json file
import json
import os
import csv

# Search the current directory for the JSON file (service account key)
# to set the GOOGLE_APPLICATION_CREDENTIALS environment variable.
files = glob.glob("*.json")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]

project_id = "my-project-1-485707"
topic_name = "desginTopic"   # change to your topic name if needed

# CSV file name (must be in same folder as this script unless you change path)
csv_file_name = "Labels.csv"

# create a publisher and get the topic path for the publisher
publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_name)

print(f"Publishing CSV records to {topic_path}...\n")

# Read CSV and publish each row
with open(csv_file_name, newline="", encoding="utf-8") as f:
    reader = csv.DictReader(f)

    for row in reader:
        # Convert each record (row) into a dictionary
        record_dict = dict(row)

        # Serialize dictionary into a message (JSON string -> bytes)
        message_bytes = json.dumps(record_dict).encode("utf-8")

        # Publish the message to the topic
        future = publisher.publish(topic_path, message_bytes)
        future.result()  # ensure publish completes

        print(f"Produced record: {record_dict}")
