#!/usr/bin/env python3
"""Test database connection from host to Docker container"""
import psycopg2
import subprocess
import sys

print("Testing PostgreSQL connection...")
print("=" * 50)

# Test 1: Check if container is running
result = subprocess.run(['docker', 'ps', '--format', '{{.Names}}\t{{.Status}}'], 
                       capture_output=True, text=True)
print("Docker containers:")
for line in result.stdout.strip().split('\n'):
    if 'postgres' in line.lower():
        print(f"  {line}")

# Test 2: Get container IP
result = subprocess.run(
    ['docker', 'inspect', '-f', '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}', 
     'instacartpipeline-postgres-1'],
    capture_output=True, text=True)
container_ip = result.stdout.strip()
print(f"\nContainer IP: {container_ip}")

# Test 3: Try different connection methods
connections = [
    ('127.0.0.1', 'localhost (127.0.0.1)'),
    ('localhost', 'localhost (hostname)'),
    (container_ip, 'container IP'),
]

for host, description in connections:
    try:
        print(f"\nTesting {description}...")
        conn = psycopg2.connect(
            host=host,
            port=5432,
            database='instacart',
            user='postgres',
            password='postgres',
            connect_timeout=5
        )
        print(f"  ✅ SUCCESS! Connected to {host}")
        conn.close()
    except Exception as e:
        print(f"  ❌ FAILED: {e}")

print("\n" + "=" * 50)
print("If all connections failed, this is likely a Windows Firewall issue.")
print("Try these solutions:")
print("1. Allow Docker through Windows Firewall")
print("2. Restart Docker Desktop")
print("3. Use 'docker exec' to access the database instead")