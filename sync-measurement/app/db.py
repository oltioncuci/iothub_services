import logging
from datetime import datetime

from psycopg_pool import AsyncConnectionPool

logger = logging.getLogger("measurement-service.db")

class DB:
    def __init__(
        self,
        host: str,
        port: int,
        database: str,
        user: str,
        password: str,
        min_size: int,
        max_size: int,
        conn_timeout_s: float,
    ) -> None:
        conninfo = (
            f"host={host} port={port} dbname={database} "
            f"user={user} password={password} "
            f"connect_timeout={int(conn_timeout_s)} "
        )

        self._pool = AsyncConnectionPool(
            conninfo=conninfo,
            min_size=min_size,
            max_size=max_size,
            open=False,
            timeout=conn_timeout_s
        )

    async def open(self) -> None:
        await self._pool.open(wait=True)
        logger.info("db_pool_opened", extra={"min_size": self._pool.min_size, "max_size": self._pool.max_size})

    async def stop(self) -> None:
        await self._pool.close()
        logger.info("db_pool_closed")

    async def health_check(self) -> bool:
        try:
            async with self._pool.connection() as conn:
                await conn.execute("SELECT 1")
            return True
        except Exception:
            logger.exception("db_health_check_failed")
            return False

    async def get_sensors(self, dev_eui: str) -> list[tuple]:
        sql = """ 
            SELECT
                st.name,
                st.id,
                s.id
            FROM "SensorType" st
            INNER JOIN "Sensor" s ON st.id = s.sensortypeid
            INNER JOIN "Device" dv ON dv.id = s.deviceid
            WHERE dv.deveui = %s
        """

        async with self._pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, (dev_eui,))
                return await cur.fetchall()

    async def insert_measurements(
        self,
        rows: list[tuple[int, object, datetime]],
    ) -> tuple[int, int]:
        if not rows:
            return 0, 0

        values_sql = ", ".join(["(%s, %s, %s)"] * len(rows))

        params = []
        for sensorid, value, measuredts in rows:
            params.extend([sensorid, value, measuredts])

        sql = f"""
            INSERT INTO "SensorMeasurement" (sensorid, value, measuredts)
            VALUES {values_sql}
            RETURNING sensorid;

        """

        async with self._pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, params)
                inserted_rows = await cur.fetchall()
                await conn.commit()

        return len(inserted_rows), len(rows)
        #return len(rows)