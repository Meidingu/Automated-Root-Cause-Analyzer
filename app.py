from flask import Flask, render_template
from confluent_kafka import Consumer
import pandas as pd
import json

app = Flask(__name__)

def consume():
    consumer = Consumer({
        'bootstrap.servers':'localhost:9092',
        'group.id':'alarm-group',
        'auto.offset.reset':'latest'
    })
    consumer.subscribe(['network-alarms'])
    messages=[]
    for _ in range(20):
        msg=consumer.poll(1.0)
        if msg is None: continue
        if msg.error(): continue
        messages.append(json.loads(msg.value().decode()))
    consumer.close()
    return pd.DataFrame(messages)

def analyze(df):
    if df.empty:
        return df
    df["suggestion"]=""
    for i,row in df.iterrows():
        msg=str(row).lower()
        if "down" in msg:
            df.at[i,"suggestion"]="Check cable or interface"
        else:
            df.at[i,"suggestion"]="Manual analysis"
    return df

@app.route("/")
def dashboard():
    df=consume()
    df=analyze(df)
    return render_template("dashboard.html",
                           table=df.to_html(index=False, classes="data"))

app.run(debug=True)
