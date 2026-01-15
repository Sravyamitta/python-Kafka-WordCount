import praw
import time
from kafka import KafkaProducer
import json

# Configuring Reddit API (PRAW)
reddit = praw.Reddit(
    client_id='Oc9LNObUgobt5z_-mTYgmw',
    client_secret='u8HqvO9E9eejoPBmkzRL1jmaEUN6tg',
    password="",     # keep empty if your Reddit app doesn't require it
    user_agent="testscript by u/One_Play_4906",
    username="One_Play_4906"
)

# Setting up Kafka Producer
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Fetching comments from subreddit and sending to Kafka topic1
def stream_reddit_comments(subreddit_name):
    subreddit = reddit.subreddit(subreddit_name)
    print(f"🔄 Streaming live comments from r/{subreddit_name}...")

    for comment in subreddit.stream.comments(skip_existing=True):
        msg = {"comment": comment.body}
        producer.send('topic1', value=msg)
        print("➡️  Sent to topic1:", comment.body)
        time.sleep(1)

if __name__ == "__main__":
    stream_reddit_comments('news')
