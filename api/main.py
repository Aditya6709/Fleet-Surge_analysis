
import json
import mysql.connector
import redis

from fastapi import FastAPI
from fastapi.encoders import jsonable_encoder


# Create the API
app = FastAPI()


# Connect to Redis
redis_db = redis.Redis(
    host="localhost",
    port=6379,
    decode_responses=True
)


# MySQL connection details
MYSQL = {
    "host": "localhost",
    "user": "root",
    "password": "rootpassword",
    "database": "fleet_surge"
}


# Function to get data from MySQL
def get_data(sql, values=()):
    connection = mysql.connector.connect(**MYSQL)

    cursor = connection.cursor(dictionary=True)
    cursor.execute(sql, values)

    result = cursor.fetchall()

    cursor.close()
    connection.close()

    return result


# API 1: Get surge for a particular zone
@app.get("/surge/{zone_id}")
def get_surge(zone_id: str):

    # Step 1: Create a Redis key
    key = "surge:" + zone_id

    # Step 2: Check Redis
    saved_data = redis_db.get(key)

    # Step 3: If data exists, return it
    if saved_data is not None:
        return {
            "source": "redis",
            "data": json.loads(saved_data)
        }

    # Step 4: Otherwise, get data from MySQL
    sql = """
        SELECT m.zone_id, z.zone_name, z.base_fare,
               m.window_start, m.active_drivers,
               m.ride_requests, m.surge_multiplier
        FROM zone_window_metrics m
        JOIN zones z ON m.zone_id = z.zone_id
        WHERE m.zone_id = %s
        ORDER BY m.window_start DESC
        LIMIT 1
    """

    rows = get_data(sql, (zone_id,))

    # Step 5: Take the latest row
    if len(rows) == 0:
        return {"data": None}

    result = rows[0]

    # Step 6: Save the result in Redis for 15 seconds
    result_json = json.dumps(jsonable_encoder(result))
    redis_db.setex(key, 15, result_json)

    # Step 7: Return the result
    return {
        "source": "mysql",
        "data": result
    }


# API 2: Get recent surge alerts
@app.get("/alerts")
def get_alerts():

    sql = """
        SELECT id, zone_id, window_start,
               surge_multiplier, triggered_at
        FROM surge_alerts
        ORDER BY id DESC
        LIMIT 20
    """

    return get_data(sql)
