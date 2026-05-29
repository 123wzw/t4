#!/usr/bin/env python3
import json
import time
import logging
from typing import List, Dict, Any, Optional
from neo4j import GraphDatabase, Transaction
from neo4j.exceptions import ServiceUnavailable, TransientError
from dataclasses import dataclass, asdict
from datetime import datetime
import threading
import sys

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@dataclass
class ChangeEvent:
    operation: str
    schema: str
    table: str
    old_data: Optional[Dict[str, Any]]
    new_data: Optional[Dict[str, Any]]
    lsn: str
    timestamp: datetime


@dataclass
class SyncStatus:
    last_lsn: str
    processed_count: int
    failed_count: int
    last_sync_time: Optional[datetime]


class Neo4jClient:
    def __init__(self, uri: str, username: str, password: str, database: str = "neo4j",
                 max_retry_attempts: int = 5, retry_delay_ms: int = 1000):
        self.uri = uri
        self.username = username
        self.password = password
        self.database = database
        self.max_retry_attempts = max_retry_attempts
        self.retry_delay_ms = retry_delay_ms
        self.driver = None
        self.status = SyncStatus(
            last_lsn="0/0",
            processed_count=0,
            failed_count=0,
            last_sync_time=None
        )
        self._lock = threading.Lock()
        self._dead_letter_queue: List[Dict[str, Any]] = []
        self._connect()

    def _connect(self):
        try:
            self.driver = GraphDatabase.driver(
                self.uri,
                auth=(self.username, self.password)
            )
            self.driver.verify_connectivity()
            logger.info("Successfully connected to Neo4j")
        except Exception as e:
            logger.error(f"Failed to connect to Neo4j: {e}")
            raise

    def close(self):
        if self.driver:
            self.driver.close()
            logger.info("Neo4j connection closed")

    def _retry_on_failure(self, func, *args, **kwargs):
        for attempt in range(self.max_retry_attempts):
            try:
                return func(*args, **kwargs)
            except (ServiceUnavailable, TransientError) as e:
                if attempt < self.max_retry_attempts - 1:
                    delay = self.retry_delay_ms * (2 ** attempt) / 1000
                    logger.warning(f"Attempt {attempt + 1} failed: {e}, retrying in {delay}s...")
                    time.sleep(delay)
                else:
                    raise
            except Exception as e:
                raise

    def write_batch(self, events: List[Dict[str, Any]]) -> bool:
        try:
            return self._retry_on_failure(self._write_batch_internal, events)
        except Exception as e:
            logger.error(f"Failed to write batch after all retries: {e}")
            with self._lock:
                self.status.failed_count += len(events)
            return False

    def _write_batch_internal(self, events: List[Dict[str, Any]]) -> bool:
        with self.driver.session(database=self.database) as session:
            result = session.execute_write(self._process_events_tx, events)
            
            with self._lock:
                self.status.processed_count += len(events)
                if events:
                    self.status.last_lsn = events[-1].get("lsn", "0/0")
                    self.status.last_sync_time = datetime.now()
            
            return result

    def _process_events_tx(self, tx: Transaction, events: List[Dict[str, Any]]) -> bool:
        sorted_events = self._sort_events_for_safe_processing(events)
        
        failed_events = []
        for event_data in sorted_events:
            try:
                self._process_single_event(tx, event_data)
            except Exception as e:
                event_id = f"{event_data.get('table')}/{event_data.get('operation')}"
                logger.error(f"Failed to process event {event_id}: {e}")
                failed_events.append(event_data)
                with self._lock:
                    self.status.failed_count += 1

        if failed_events:
            self._dead_letter_queue.extend(failed_events)
            logger.warning(f"Moved {len(failed_events)} events to dead letter queue")

        return True

    def _sort_events_for_safe_processing(self, events: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        def sort_key(event: Dict[str, Any]) -> int:
            table = event.get("table", "")
            operation = event.get("operation", "")

            if table == "user_relations" and operation == "DELETE":
                return 0
            if table == "user_relations":
                return 1
            if table == "users" and operation == "INSERT":
                return 2
            if table == "users" and operation == "UPDATE":
                return 3
            if table == "users" and operation == "DELETE":
                return 4
            return 5

        return sorted(events, key=sort_key)

    def _process_single_event(self, tx: Transaction, event_data: Dict[str, Any]):
        operation = event_data.get("operation")
        table = event_data.get("table")
        new_data = event_data.get("new_data") or {}
        old_data = event_data.get("old_data") or {}

        if table == "user_relations":
            self._handle_user_relation(tx, operation, new_data, old_data)
        elif table == "users":
            self._handle_user(tx, operation, new_data, old_data)

    def _handle_user(self, tx: Transaction, operation: str,
                      new_data: Dict[str, Any], old_data: Dict[str, Any]):
        if operation == "INSERT":
            self._create_user_node(tx, new_data)
        elif operation == "UPDATE":
            self._update_user_node(tx, new_data, old_data)
        elif operation == "DELETE":
            self._delete_user_node(tx, old_data)

    def _handle_user_relation(self, tx: Transaction, operation: str,
                             new_data: Dict[str, Any], old_data: Dict[str, Any]):
        if operation == "INSERT":
            self._create_relationship(tx, new_data)
        elif operation == "UPDATE":
            self._update_relationship(tx, new_data, old_data)
        elif operation == "DELETE":
            self._delete_relationship(tx, old_data)

    def _create_user_node(self, tx: Transaction, data: Dict[str, Any]):
        user_id = data.get("user_id") or data.get("id")
        if not user_id:
            return

        props = self._build_properties(data)
        last_modified_at = data.get("last_modified_at")
        sync_source = data.get("sync_source", "PG")
        sync_version = data.get("sync_version", 1)

        query = """
        MERGE (u:User {id: $user_id})
        SET u += $props,
            u.last_modified_at = coalesce($last_modified_at, datetime()),
            u.sync_source = coalesce(u.sync_source, $sync_source),
            u.sync_version = coalesce(u.sync_version, 0) + 1
        """
        tx.run(
            query,
            user_id=str(user_id),
            props=props,
            last_modified_at=last_modified_at,
            sync_source=sync_source,
        )
        logger.debug(f"Created/Updated user node: {user_id} source={sync_source}")

    def _update_user_node(self, tx: Transaction, new_data: Dict[str, Any],
                          old_data: Dict[str, Any]):
        old_id = old_data.get("user_id") or old_data.get("id")
        new_id = new_data.get("user_id") or new_data.get("id")

        if old_id and new_id and old_id != new_id:
            self._delete_user_node(tx, old_data)
            self._create_user_node(tx, new_data)
        elif new_id:
            self._create_user_node(tx, new_data)

    def _delete_user_node(self, tx: Transaction, data: Dict[str, Any]):
        user_id = data.get("user_id") or data.get("id")
        if not user_id:
            return

        cleanup_query = """
        MATCH (u:User {id: $user_id})
        OPTIONAL MATCH (u)-[out_rel]->(out_target)
        OPTIONAL MATCH (u)<-[in_rel]-(in_source)
        WITH u, collect(out_rel) + collect(in_rel) AS all_rels
        UNWIND all_rels AS rel
        DELETE rel
        WITH DISTINCT u
        DELETE u
        """
        tx.run(cleanup_query, user_id=str(user_id))
        logger.info(f"Cascading delete user node and all relationships: {user_id}")

    def _create_relationship(self, tx: Transaction, data: Dict[str, Any]):
        from_user_id = data.get("from_user_id") or data.get("source_id")
        to_user_id = data.get("to_user_id") or data.get("target_id")
        rel_type = data.get("relation_type") or data.get("type") or "FOLLOWS"

        if not from_user_id or not to_user_id:
            return

        rel_type = rel_type.upper().replace(" ", "_")
        props = self._build_properties(data)
        last_modified_at = data.get("last_modified_at")
        sync_source = data.get("sync_source", "PG")
        sync_version = data.get("sync_version", 1)

        query = f"""
        MERGE (from:User {{id: $from_id}})
        MERGE (to:User {{id: $to_id}})
        MERGE (from)-[r:{rel_type}]->(to)
        SET r += $props,
            r.last_modified_at = coalesce($last_modified_at, datetime()),
            r.sync_source = coalesce(r.sync_source, $sync_source),
            r.sync_version = coalesce(r.sync_version, 0) + 1
        """
        tx.run(
            query,
            from_id=str(from_user_id),
            to_id=str(to_user_id),
            props=props,
            last_modified_at=last_modified_at,
            sync_source=sync_source,
        )
        logger.debug(f"Created relationship: {from_user_id} -[{rel_type}]-> {to_user_id} source={sync_source}")

    def _update_relationship(self, tx: Transaction, new_data: Dict[str, Any],
                              old_data: Dict[str, Any]):
        old_from = old_data.get("from_user_id") or old_data.get("source_id")
        old_to = old_data.get("to_user_id") or old_data.get("target_id")
        new_from = new_data.get("from_user_id") or new_data.get("source_id")
        new_to = new_data.get("to_user_id") or new_data.get("target_id")

        if (old_from and old_to and new_from and new_to and
            (old_from != new_from or old_to != new_to)):
            self._delete_relationship(tx, old_data)

        self._create_relationship(tx, new_data)

    def _delete_relationship(self, tx: Transaction, data: Dict[str, Any]):
        from_user_id = data.get("from_user_id") or data.get("source_id")
        to_user_id = data.get("to_user_id") or data.get("target_id")
        rel_type = data.get("relation_type") or data.get("type") or "FOLLOWS"

        if not from_user_id or not to_user_id:
            return

        rel_type = rel_type.upper().replace(" ", "_")

        if not rel_type or not rel_type.replace("_", "").isalnum():
            logger.warning(f"Invalid relationship type '{rel_type}', falling back to generic delete")
            self._delete_relationships_generic(tx, from_user_id, to_user_id)
            return

        query = f"""
        OPTIONAL MATCH (from:User {{id: $from_id}})-[r:{rel_type}]->(to:User {{id: $to_id}})
        DELETE r
        """
        tx.run(query, from_id=str(from_user_id), to_id=str(to_user_id))
        logger.debug(f"Deleted relationship: {from_user_id} -[{rel_type}]-> {to_user_id}")

    def _delete_relationships_generic(self, tx: Transaction, from_user_id: str, to_user_id: str):
        query = """
        OPTIONAL MATCH (from:User {id: $from_id})-[r]->(to:User {id: $to_id})
        DELETE r
        """
        tx.run(query, from_id=str(from_user_id), to_id=str(to_user_id))
        logger.debug(f"Deleted all relationships: {from_user_id} -> {to_user_id}")

    def _build_properties(self, data: Dict[str, Any]) -> Dict[str, Any]:
        props = {}
        excluded_keys = [
            "from_user_id", "to_user_id", "user_id", "id",
            "source_id", "target_id", "relation_type", "type",
            "last_modified_at", "sync_source", "sync_version",
        ]
        for key, value in data.items():
            if key not in excluded_keys:
                if value is not None:
                    props[key] = value
        return props

    def sync_user_relationships(self, user_id: str) -> Dict[str, Any]:
        with self.driver.session(database=self.database) as session:
            return session.execute_read(self._get_user_relationships_tx, user_id)

    def _get_user_relationships_tx(self, tx: Transaction, user_id: str) -> Dict[str, Any]:
        query = """
        MATCH (u:User {id: $user_id})
        OPTIONAL MATCH (u)-[outgoing]->(out)
        OPTIONAL MATCH (u)<-[incoming]-(in)
        RETURN u,
               collect(DISTINCT outgoing) as out_rels,
               collect(DISTINCT out) as out_nodes,
               collect(DISTINCT incoming) as in_rels,
               collect(DISTINCT in) as in_nodes
        """
        result = tx.run(query, user_id=str(user_id))
        record = result.single()

        if not record:
            return {"user": None, "outgoing": [], "incoming": []}

        return {
            "user": dict(record["u"]),
            "outgoing": [dict(r) for r in record["out_rels"]],
            "incoming": [dict(r) for r in record["in_rels"]]
        }

    def get_sync_status(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "last_lsn": self.status.last_lsn,
                "processed_count": self.status.processed_count,
                "failed_count": self.status.failed_count,
                "dead_letter_count": len(self._dead_letter_queue),
                "last_sync_time": (
                    self.status.last_sync_time.isoformat()
                    if self.status.last_sync_time else None
                )
            }

    def get_dead_letter_queue(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self._dead_letter_queue)

    def replay_dead_letter_queue(self) -> Dict[str, int]:
        with self._lock:
            events = list(self._dead_letter_queue)
            self._dead_letter_queue.clear()

        if not events:
            return {"replayed": 0, "failed": 0}

        success_count = 0
        still_failed = []
        for event in events:
            try:
                with self.driver.session(database=self.database) as session:
                    session.execute_write(self._process_single_event, event)
                success_count += 1
            except Exception as e:
                logger.error(f"Replay failed for event: {e}")
                still_failed.append(event)

        with self._lock:
            self._dead_letter_queue.extend(still_failed)

        return {"replayed": success_count, "failed": len(still_failed)}

    def cleanup_orphaned_relationships(self) -> Dict[str, int]:
        with self.driver.session(database=self.database) as session:
            result = session.execute_write(self._cleanup_orphaned_rels_tx)
        logger.info(f"Orphan cleanup: {result}")
        return result

    def _cleanup_orphaned_rels_tx(self, tx: Transaction) -> Dict[str, int]:
        outgoing_query = """
        MATCH (u:User)-[r]->(target:User)
        WHERE NOT EXISTS {
            MATCH (pg_user) WHERE pg_user.id = u.id AND labels(pg_user) = ['User']
        }
        WITH collect(r) AS rels
        UNWIND rels AS rel
        DELETE rel
        RETURN count(rel) AS deleted_count
        """
        out_result = tx.run(outgoing_query)
        out_deleted = 0
        for record in out_result:
            out_deleted = record.get("deleted_count", 0)

        incoming_query = """
        MATCH (source:User)-[r]->(u:User)
        WHERE NOT EXISTS {
            MATCH (pg_user) WHERE pg_user.id = u.id AND labels(pg_user) = ['User']
        }
        WITH collect(r) AS rels
        UNWIND rels AS rel
        DELETE rel
        RETURN count(rel) AS deleted_count
        """
        in_result = tx.run(incoming_query)
        in_deleted = 0
        for record in in_result:
            in_deleted = record.get("deleted_count", 0)

        return {"outgoing_deleted": out_deleted, "incoming_deleted": in_deleted}

    def cleanup_phantom_nodes(self) -> Dict[str, int]:
        with self.driver.session(database=self.database) as session:
            result = session.execute_write(self._cleanup_phantom_nodes_tx)
        logger.info(f"Phantom node cleanup: {result}")
        return result

    def _cleanup_phantom_nodes_tx(self, tx: Transaction) -> Dict[str, int]:
        query = """
        MATCH (u:User)
        WHERE size(keys(u)) = 1 AND exists(u.id)
        AND NOT EXISTS {
            MATCH (u)-[r]-()
        }
        DELETE u
        RETURN count(u) AS deleted_count
        """
        result = tx.run(query)
        deleted = 0
        for record in result:
            deleted = record.get("deleted_count", 0)
        return {"phantom_nodes_deleted": deleted}

    def full_sync(self, pg_connection_params: Dict[str, str]) -> bool:
        import psycopg2
        from psycopg2.extras import RealDictCursor

        try:
            conn = psycopg2.connect(**pg_connection_params)
            cursor = conn.cursor(cursor_factory=RealDictCursor)

            cursor.execute("SELECT * FROM users")
            users = cursor.fetchall()

            with self.driver.session(database=self.database) as session:
                session.execute_write(self._full_sync_users_tx, users)

            cursor.execute("SELECT * FROM user_relations")
            relations = cursor.fetchall()

            with self.driver.session(database=self.database) as session:
                session.execute_write(self._full_sync_relations_tx, relations)

            logger.info(f"Full sync completed: {len(users)} users, {len(relations)} relations")
            return True

        except Exception as e:
            logger.error(f"Full sync failed: {e}")
            return False
        finally:
            if 'conn' in locals():
                conn.close()

    def _full_sync_users_tx(self, tx: Transaction, users: List[Dict[str, Any]]):
        for user in users:
            self._create_user_node(tx, dict(user))

    def _full_sync_relations_tx(self, tx: Transaction, relations: List[Dict[str, Any]]):
        for rel in relations:
            self._create_relationship(tx, dict(rel))


class EventProcessor:
    def __init__(self, neo4j_client: Neo4jClient, batch_size: int = 100):
        self.neo4j_client = neo4j_client
        self.batch_size = batch_size
        self.batch: List[Dict[str, Any]] = []
        self._lock = threading.Lock()

    def add_event(self, event: Dict[str, Any]):
        with self._lock:
            self.batch.append(event)
            if len(self.batch) >= self.batch_size:
                self._flush()

    def _flush(self):
        if self.batch:
            batch_copy = self.batch.copy()
            self.batch.clear()
            self.neo4j_client.write_batch(batch_copy)

    def force_flush(self):
        with self._lock:
            self._flush()


def load_config(config_path: str = "config.yaml") -> Dict[str, Any]:
    import yaml
    with open(config_path, 'r', encoding='utf-8') as f:
        return yaml.safe_load(f)


if __name__ == "__main__":
    config = load_config()

    client = Neo4jClient(
        uri=config["neo4j"]["uri"],
        username=config["neo4j"]["username"],
        password=config["neo4j"]["password"],
        database=config["neo4j"].get("database", "neo4j"),
        max_retry_attempts=config["sync"]["retry_attempts"],
        retry_delay_ms=config["sync"]["retry_delay_ms"]
    )

    processor = EventProcessor(client, batch_size=config["sync"]["batch_size"])

    try:
        logger.info("Neo4j client running...")
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        processor.force_flush()
        client.close()
        logger.info("Stopped")
