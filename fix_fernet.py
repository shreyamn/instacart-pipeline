#!/usr/bin/env python3
import pathlib

p = pathlib.Path('docker-compose.yml')
c = p.read_text()
old_key = 'AIRFLOW__CORE__FERNET_KEY: "fernetkey"'
new_key = 'AIRFLOW__CORE__FERNET_KEY: "Td_BFKvKS0QSLn-55fT4I5ixqZIHvV1H6wmUspruXxQ="'
c = c.replace(old_key, new_key)
p.write_text(c)
print("Fixed docker-compose.yml with valid Fernet key")
print(f"Replaced {old_key} with {new_key}")