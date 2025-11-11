import asyncio, json
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"

async def consume_and_alert():
    consumer = AIOKafkaConsumer(
        "user_events",
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="herd-detector"
    )
    producer = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP_SERVERS)

    await consumer.start()
    await producer.start()
    counts = {}

    print("✅ Stream processor running...")

    try:
        async for msg in consumer:
            event = json.loads(msg.value)
            pid = event.get("product_id")
            if not pid:
                continue

            counts[pid] = counts.get(pid, 0) + 1

            # Simple spike logic: every 3rd event triggers an alert
            if counts[pid] % 3 == 0:
                alert = {
                    "product_id": pid,
                    "count": counts[pid],
                    "timestamp": event.get("timestamp")
                }
                print("⚠️ ALERT:", alert)
                await producer.send("alerts", json.dumps(alert).encode())
    finally:
        await consumer.stop()
        await producer.stop()

if __name__ == "__main__":
    asyncio.run(consume_and_alert())
