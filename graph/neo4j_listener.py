#!/usr/bin/env python3
import json
import time
import logging
import threading
import sys
import os
from typing import List, Dict, Any, Optional, Callable
from datetime import datetime, timedelta
from dataclasses import dataclass

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from neo4j import GraphDatabase, Transaction
import yaml

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@dataclass
class Neo4jChangeEvent:
    operation: str
    table: str
    node_id: str
    record_id: Optional[int]
    data: Dict[str, Any]
    old_data: Optional[Dict[str, Any]]
    last_modified_at: datetime
    sync_source: str
    sync_version: int
    timestamp: datetime


class Neo4jChangeListener:
    def __init__(
        self,
        uri: str,
        username: str,
        password: str,
        database: str = "neo4j",
        poll_interval: int = 2000,
        on_change_callback: Optional[Callable[[Neo4jChangeEvent], None]] = None,
    ):
        self.uri = uri
        self.username = username
        self.password = password
        self.database = database
        self.poll_interval = poll_interval / 1000.0
        self.on_change_callback = on_change_callback
        self.driver = None
        self.last_poll_time = datetime.utcnow() - timedelta(hours=1)
        self.processed_node_ids = set()
        self.running = False
        self.poll_thread = None
        self._lock = threading.Lock()
        self._connect()

    def _connect(self):
        try:
            self.driver = GraphDatabase.driver(
                self.uri,
                auth=(self.username, self.password)
            )
            self.driver.verify_connectivity()
            logger.info("Neo4j change listener connected successfully")
        except Exception as e:
            logger.error(f"Failed to connect to Neo4j for listener: {e}")
            raise

    def close(self):
        self.running = False
        if self.poll_thread:
            self.poll_thread.join(timeout=5)
        if self.driver:
            self.driver.close()
            logger.info("Neo4j change listener connection closed")

    def start(self):
        self.running = True
        self.poll_thread = threading.Thread(target=self._poll_loop, daemon=True)
        self.poll_thread.start()
        logger.info("Neo4j change listener started")

    def stop(self):
        self.running = False
        logger.info("Neo4j change listener stopped")

    def _poll_loop(self):
        while self.running:
            try:
                self._poll_for_changes()
            except Exception as e:
                logger.error(f"Error in poll loop: {e}")
            time.sleep(self.poll_interval)

    def _poll_for_changes(self):
        with self._lock:
            current_time = datetime.utcnow()
            poll_from_time = self.last_poll_time

            user_changes = self._get_user_changes(poll_from_time)
            relation_changes = self._get_relation_changes(poll_from_time)

            all_changes = user_changes + relation_changes
            all_changes.sort(key=lambda x: x.last_modified_at)

            for change in all_changes:
                if change.sync_source == "PG":
                    logger.debug(f"Skipping change from PG source: {change.node_id}")
                    continue

                node_key = f"{change.table}:{change.node_id}:{change.last_modified_at.isoformat()}"
                if node_key in self.processed_node_ids:
                    continue

                self.processed_node_ids.add(node_key)
                if len(self.processed_node_ids) > 10000:
                    self.processed_node_ids = set(list(self.processed_node_ids)[-5000:])

                logger.info(
                    f"Detected Neo4j change: {change.operation} on {change.table} "
                    f"id={change.record_id} source={change.sync_source}"
                )

                if self.on_change_callback:
                    try:
                        self.on_change_callback(change)
                    except Exception as e:
                        logger.error(f"Error in change callback: {e}")

            self.last_poll_time = current_time

    def _get_user_changes(self, since: datetime) -> List[Neo4jChangeEvent]:
        query = """
        MATCH (u:User)
        WHERE u.last_modified_at > $since
        OPTIONAL MATCH (u)-[rel]->()
        WITH u, collect(DISTINCT {
            type: type(rel),
            target_id: head([x IN nodes(rel) WHERE id(x) <> id(u) | x.id]),
            props: properties(rel)
        }) AS outgoing_rels
        RETURN
            id(u) as node_id,
            u.id as record_id,
            u.last_modified_at as last_modified_at,
            coalesce(u.sync_source, 'NEO4J') as sync_source,
            coalesce(u.sync_version, 1) as sync_version,
            properties(u) as props
        ORDER BY u.last_modified_at ASC
        """

        changes = []
        with self.driver.session(database=self.database) as session:
            result = session.run(query, since=since)
            for record in result:
                props = dict(record["props"])
                last_mod = record["last_modified_at"]
                if last_mod.tzinfo is None:
                    last_mod = last_mod.replace(tzinfo=time.timezone.utc)

                change = Neo4jChangeEvent(
                    operation="UPDATE",
                    table="users",
                    node_id=str(record["node_id"]),
                    record_id=record.get("record_id"),
                    data={
                        "username": props.get("username"),
                        "email": props.get("email"),
                        "display_name": props.get("display_name"),
                    },
                    old_data=None,
                    last_modified_at=last_mod,
                    sync_source=record.get("sync_source", "NEO4J"),
                    sync_version=record.get("sync_version", 1),
                    timestamp=datetime.now(),
                )
                changes.append(change)

        return changes

    def _get_relation_changes(self, since: datetime) -> List[Neo4jChangeEvent]:
        query = """
        MATCH (from:User)-[rel]->(to:User)
        WHERE rel.last_modified_at > $since
        RETURN
            id(rel) as rel_id,
            type(rel) as relation_type,
            from.id as from_user_id,
            to.id as to_user_id,
            rel.last_modified_at as last_modified_at,
            coalesce(rel.sync_source, 'NEO4J') as sync_source,
            coalesce(rel.sync_version, 1) as sync_version,
            properties(rel) as props
        ORDER BY rel.last_modified_at ASC
        """

        changes = []
        with self.driver.session(database=self.database) as session:
            result = session.run(query, since=since)
            for record in result:
                last_mod = record["last_modified_at"]
                if last_mod.tzinfo is None:
                    last_mod = last_mod.replace(tzinfo=time.timezone.utc)

                props = dict(record["props"])
                rel_id = record["rel_id"]

                change = Neo4jChangeEvent(
                    operation="UPDATE",
                    table="user_relations",
                    node_id=str(rel_id),
                    record_id=props.get("id"),
                    data={
                        "from_user_id": record.get("from_user_id"),
                        "to_user_id": record.get("to_user_id"),
                        "relation_type": record.get("relation_type"),
                    },
                    old_data=None,
                    last_modified_at=last_mod,
                    sync_source=record.get("sync_source", "NEO4J"),
                    sync_version=record.get("sync_version", 1),
                    timestamp=datetime.now(),
                )
                changes.append(change)

        return changes

    def get_record_state(self, table_name: str, record_id: int) -> Optional[Dict[str, Any]]:
        if table_name == "users":
            query = """
            MATCH (u:User {id: $record_id})
            RETURN
                u.id as id,
                u.last_modified_at as last_modified_at,
                coalesce(u.sync_source, 'NEO4J') as sync_source,
                coalesce(u.sync_version, 1) as sync_version,
                properties(u) as data
            """
        elif table_name == "user_relations":
            query = """
            MATCH (from:User)-[rel]->(to:User)
            WHERE rel.id = $record_id
            RETURN
                rel.id as id,
                rel.last_modified_at as last_modified_at,
                coalesce(rel.sync_source, 'NEO4J') as sync_source,
                coalesce(rel.sync_version, 1) as sync_version,
                {
                    from_user_id: from.id,
                    to_user_id: to.id,
                    relation_type: type(rel)
                } as data
            """
        else:
            return None

        with self.driver.session(database=self.database) as session:
            result = session.run(query, record_id=str(record_id))
            record = result.single()
            if not record:
                return None

            last_mod = record["last_modified_at"]
            if last_mod and last_mod.tzinfo is None:
                last_mod = last_mod.replace(tzinfo=time.timezone.utc)

            return {
                "id": record.get("id"),
                "last_modified_at": last_mod,
                "sync_source": record.get("sync_source", "NEO4J"),
                "sync_version": record.get("sync_version", 1),
                "data": record.get("data"),
            }

    def apply_resolution_to_neo4j(
        self,
        table_name: str,
        record_id: int,
        data: Dict[str, Any],
        sync_source: str,
    ) -> bool:
        try:
            with self.driver.session(database=self.database) as session:
                if table_name == "users":
                    return session.execute_write(
                        self._update_user_node, record_id, data, sync_source
                    )
                elif table_name == "user_relations":
                    return session.execute_write(
                        self._update_user_relation, record_id, data, sync_source
                    )
            return False
        except Exception as e:
            logger.error(f"Failed to apply resolution to Neo4j: {e}")
            return False

    def _update_user_node(
        self,
        tx: Transaction,
        record_id: int,
        data: Dict[str, Any],
        sync_source: str,
    ) -> bool:
        query = """
        MERGE (u:User {id: $record_id})
        SET
            u.username = $username,
            u.email = $email,
            u.display_name = $display_name,
            u.sync_source = $sync_source,
            u.last_modified_at = datetime(),
            u.sync_version = coalesce(u.sync_version, 0) + 1
        """
        result = tx.run(
            query,
            record_id=str(record_id),
            username=data.get("username"),
            email=data.get("email"),
            display_name=data.get("display_name"),
            sync_source=sync_source,
        )
        return result.consume().counters.nodes_updated > 0

    def _update_user_relation(
        self,
        tx: Transaction,
        record_id: int,
        data: Dict[str, Any],
        sync_source: str,
    ) -> bool:
        rel_type = data.get("relation_type", "FOLLOWS").upper().replace(" ", "_")

        query = f"""
        MATCH (from:User {{id: $from_id}})
        MATCH (to:User {{id: $to_id}})
        MERGE (from)-[r:{rel_type}]->(to)
        SET
            r.sync_source = $sync_source,
            r.last_modified_at = datetime(),
            r.sync_version = coalesce(r.sync_version, 0) + 1
        """
        result = tx.run(
            query,
            from_id=str(data.get("from_user_id")),
            to_id=str(data.get("to_user_id")),
            sync_source=sync_source,
        )
        return result.consume().counters.relationships_updated > 0


def load_config(config_path: str = "config.yaml") -> Dict[str, Any]:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


if __name__ == "__main__":
    config = load_config()
    neo4j_config = config["neo4j"]

    def print_change(change: Neo4jChangeEvent):
        logger.info(f"Change detected: {change.operation} {change.table} "
                    f"record_id={change.record_id} source={change.sync_source}")

    listener = Neo4jChangeListener(
        uri=neo4j_config["uri"],
        username=neo4j_config["username"],
        password=neo4j_config["password"],
        database=neo4j_config.get("database", "neo4j"),
        poll_interval=config["sync"].get("poll_interval", 2000),
        on_change_callback=print_change,
    )

    try:
        listener.start()
        logger.info("Neo4j change listener running...")
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        listener.close()
        logger.info("Stopped")
