import asyncpg
import logging
import json
from typing import List, Dict, Any

logger = logging.getLogger(__name__)

class PostgresClient:
    def __init__(self, dsn: str):
        self.dsn = dsn
        self.pool: asyncpg.Pool = None

    async def connect(self):
        """Initializes the asyncpg connection pool."""
        if not self.pool:
            try:
                self.pool = await asyncpg.create_pool(dsn=self.dsn)
                logger.info("Successfully connected to PostgreSQL/TimescaleDB.")
            except Exception as e:
                logger.error("Failed to connect to PostgreSQL: %s", e)
                raise

    async def close(self):
        """Closes the connection pool."""
        if self.pool:
            await self.pool.close()
            logger.info("Closed PostgreSQL connection pool.")

    async def bulk_insert_telemetry(self, records: List[Dict[str, Any]]):
        """
        Performs a high-performance bulk insert of telemetry readings into TimescaleDB.
        """
        if not self.pool:
            raise RuntimeError("Database pool is not initialized. Call connect() first.")

        query = """
            INSERT INTO telemetry_readings (
                device_id, timestamp, temperature, voltage, 
                acceleration_x, acceleration_y, acceleration_z, 
                gyro_x, gyro_y, gyro_z, metadata
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
        """

        # Map dictionaries into tuples for asyncpg's executemany
        tuples_data = [
            (
                r.get("device_id"),
                r.get("timestamp"),
                r.get("temperature"),
                r.get("voltage"),
                r.get("acceleration_x"),
                r.get("acceleration_y"),
                r.get("acceleration_z"),
                r.get("gyro_x"),
                r.get("gyro_y"),
                r.get("gyro_z"),
                json.dumps(r.get("metadata", {}))
            )
            for r in records
        ]

        async with self.pool.acquire() as connection:
            async with connection.transaction():
                await connection.executemany(query, tuples_data)

    async def get_telemetry_history(self, device_id: str, limit: int = 50) -> List[Dict[str, Any]]:
        """
        Retrieves historical telemetry rows for a given device ordered by newest first.
        """
        if not self.pool:
            raise RuntimeError("Database pool is not initialized.")

        query = """
            SELECT device_id, timestamp, temperature, voltage, 
                   acceleration_x, acceleration_y, acceleration_z, 
                   gyro_x, gyro_y, gyro_z, metadata
            FROM telemetry_readings
            WHERE device_id = $1
            ORDER BY timestamp DESC
            LIMIT $2;
        """
        rows = await self.pool.fetch(query, device_id, limit)
        return [dict(row) for row in rows]