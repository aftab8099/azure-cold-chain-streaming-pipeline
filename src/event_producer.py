"""Send simulator events to Azure Event Hubs (cloud mode).

Locally this runs in dry-run mode and just prints what it would send.
In Azure, set EVENT_HUB_CONNECTION_STRING (from Key Vault, never commit
it) and install the optional SDK:  pip install azure-eventhub

The partition key is the truck_id, so all readings from one truck land
on the same Event Hubs partition and stay in order for that truck.
"""

from __future__ import annotations

import json
import os

from src.generate_events import generate_events


def main() -> None:
    events = generate_events(seed=42)
    connection_string = os.environ.get("EVENT_HUB_CONNECTION_STRING")
    hub_name = os.environ.get("EVENT_HUB_NAME", "cold-chain-events")

    if not connection_string:
        print(f"dry-run: would send {len(events)} events to hub '{hub_name}'")
        print("sample:", json.dumps(events[0]))
        return

    from azure.eventhub import EventData, EventHubProducerClient

    producer = EventHubProducerClient.from_connection_string(
        connection_string, eventhub_name=hub_name
    )
    with producer:
        batch = producer.create_batch()
        sent = 0
        for event in events:
            data = EventData(json.dumps(event))
            try:
                batch.add(data)
            except ValueError:  # batch full: send and start a new one
                producer.send_batch(batch)
                sent += len(batch)
                batch = producer.create_batch()
                batch.add(data)
        if len(batch) > 0:
            producer.send_batch(batch)
            sent += len(batch)
    print(f"sent {sent} events to hub '{hub_name}'")


if __name__ == "__main__":
    main()
