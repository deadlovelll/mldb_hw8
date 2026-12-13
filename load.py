from datetime import datetime

from cassandra.cluster import Cluster

TABLES = {
    "events_by_user": "user_id, day",
    "events_by_type": "user_id, day, event_type",
}
EVENTS = [
    (1, "2026-12-12T09:50:00Z", 1, "view", 101),
    (1, "2026-12-12T10:00:00Z", 2, "buy", 101),
    (1, "2026-12-12T10:00:00Z", 3, "view", 102),
    (1, "2026-12-12T10:30:00Z", 4, "buy", 102),
    (2, "2026-12-12T11:00:00Z", 5, "buy", 103),
    (1, "2026-12-13T11:00:00Z", 6, "buy", 104),
]

QUERIES = [
    """SELECT ts, event_id, event_type, item_id
       FROM events_by_user
       WHERE user_id = 1 AND day = '2026-12-12'
       LIMIT 3""",
    """SELECT ts, event_id, event_type, item_id
       FROM events_by_user
       WHERE user_id = 1 AND day = '2026-12-12'
         AND ts >= '2026-12-12T10:00:00Z'
         AND ts <  '2026-12-12T10:30:00Z'""",
    """SELECT ts, event_id, item_id
       FROM events_by_type
       WHERE user_id = 1 AND day = '2026-12-12' AND event_type = 'buy'""",
]


def load(session):
    session.execute("""
        CREATE KEYSPACE IF NOT EXISTS hw8
        WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}
    """)
    session.set_keyspace("hw8")

    for table, partition_key in TABLES.items():
        session.execute(f"""
            CREATE TABLE IF NOT EXISTS {table} (
                user_id int,
                day date,
                ts timestamp,
                event_id int,
                event_type text,
                item_id int,
                PRIMARY KEY (({partition_key}), ts, event_id)
            ) WITH CLUSTERING ORDER BY (ts DESC, event_id DESC)
        """)
        insert = session.prepare(f"""
            INSERT INTO {table} (user_id, day, ts, event_id, event_type, item_id)
            VALUES (?, ?, ?, ?, ?, ?)
        """)
        for user, timestamp, event_id, kind, item in EVENTS:
            ts = datetime.fromisoformat(timestamp)
            session.execute(insert, (user, ts.date(), ts, event_id, kind, item))


def main():
    with Cluster(["cassandra"]) as cluster:
        session = cluster.connect()
        load(session)
        print("hw8: данные загружены")
        for i, query in enumerate(QUERIES, 1):
            print(f"Q{i}")
            for row in session.execute(query):
                print(row)


if __name__ == "__main__":
    main()
