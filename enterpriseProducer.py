import json

from confluent_kafka import Producer
import csv


producerConfig = {'bootstrap.servers': 'localhost:29092'}
producer = Producer(producerConfig)


def deliveryNotification(err, msg):
    if err:
        print(f"Delivery error {err}")
    else:
        print(
            f"SUCCESS: Data recieved at topic: {msg.topic()} \n --- PACKAGE --- \n {msg.value().decode('utf-8')} ")


def dataProducer(csvName, fileName, topicName):
    with open(csvName, 'r', encoding='utf-8') as fileName:
        crm_dict = csv.DictReader(fileName)

        for x in crm_dict:
            data = json.dumps(x)

            producer.produce(
                topic=topicName,
                value=data,
                callback=deliveryNotification
            )


dataProducer('crm_raw_data.csv', 'crm', 'enterprise_crm')
dataProducer('erp_raw_data.csv', 'erp', 'enterprise_erp')

producer.flush()
