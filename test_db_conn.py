import psycopg2
try:
    conn = psycopg2.connect(
        host="127.0.0.1",
        database="instacart",
        user="postgres",
        password="postgres",
        port="5432"
    )
    print("Connection successful!")
    conn.close()
except Exception as e:
    print(f"Connection failed: {e}")
