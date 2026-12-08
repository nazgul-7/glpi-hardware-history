import os
import sys
import logging
from contextlib import contextmanager
import mysql.connector
import psycopg2

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)

# Конфигурация MySQL
MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", 3306))
MYSQL_USER = os.getenv("MYSQL_USER", "user")
MYSQL_PASS = os.environ["MYSQL_PASSWORD"]
MYSQL_DB = os.getenv("MYSQL_NAME", "db_name")

# Конфигурация PostgreSQL
PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", 5432))
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASS = os.environ["PG_PASSWORD"]
PG_DB = os.getenv("PG_NAME", "db_name")

# Включение генерации отчета конфлюенс
ENABLE_CONFLUENCE_REPORT = os.getenv("ENABLE_CONFLUENCE_REPORT", "true").lower() in ("true", "1", "yes")
# Confluence Config
CONFLUENCE_URL = os.getenv("CONFLUENCE_URL","https://confluence.com")
CONFLUENCE_PAGE_ID = os.getenv("CONFLUENCE_PAGE_ID", "000000")
CONFLUENCE_TOKEN = os.getenv("CONFLUENCE_TOKEN", "")
# Максимальный размер отчёта Confluence
CONFLUENCE_MAX_REPORT_SIZE = int(os.getenv("CONFLUENCE_MAX_REPORT_SIZE", "1048576"))

# Часовой пояс для отображения дат в отчёте
REPORT_TIMEZONE = os.getenv("REPORT_TIMEZONE", "Europe/Moscow")
# Процент допустимых удалений за раз
MAX_REMOVED_RATIO = float(os.getenv("MAX_REMOVED_RATIO", "0.3"))
# Принудительное обдновление
FORCE_CONFLUENCE_UPDATE = os.getenv("FORCE_CONFLUENCE_UPDATE", "false").lower() in ("true", "1", "yes")

DEFAULT_TAG_VALUE = os.getenv("DEFAULT_TAG_VALUE", "No tag")
MYSQL_QUERY_FILEPATH = os.getenv("MYSQL_QUERY_FILEPATH", "/etc/config/fetch_mysql.sql")
# Ограничение истории в отчёте. Последние N событий для каждого отдельного комплектующего
CONFLUENCE_MAX_HISTORY_PER_DEVICE = int(os.getenv("CONFLUENCE_MAX_HISTORY_PER_DEVICE", "5"))


# MySQL Запрос по умолчанию
DEFAULT_FETCH_MYSQL_QUERY = """
SELECT
  c.id AS computer_id,
  c.name AS computer_name,
  COALESCE(NULLIF(a.tag, ''), 'No tag') AS agent_tag,
  'disk' AS device_type,
  d.id AS device_id,
  d.designation AS device_name,
  COALESCE(idh.serial, '') AS serial_number
FROM glpi_computers c
LEFT JOIN glpi_agents a ON a.items_id = c.id AND a.itemtype = 'Computer'
JOIN glpi_items_deviceharddrives idh ON idh.items_id = c.id AND idh.itemtype = 'Computer'
JOIN glpi_deviceharddrives d ON d.id = idh.deviceharddrives_id

UNION ALL

SELECT
   c.id AS computer_id,
   c.name AS computer_name,
   COALESCE(NULLIF(a.tag, ''), 'No tag') AS agent_tag,
   'ram' AS device_type,
   m.id AS device_id,
   CONCAT(COALESCE(mf.name, ''), ' ', m.designation) AS device_name,
   COALESCE(im.serial, '') AS serial_number
FROM glpi_computers c
LEFT JOIN glpi_agents a ON a.items_id = c.id AND a.itemtype = 'Computer'
JOIN glpi_items_devicememories im ON im.items_id = c.id AND im.itemtype = 'Computer'
JOIN glpi_devicememories m ON m.id = im.devicememories_id
LEFT JOIN glpi_manufacturers mf ON mf.id = m.manufacturers_id

UNION ALL

SELECT
   c.id AS computer_id,
   c.name AS computer_name,
   COALESCE(NULLIF(a.tag, ''), 'No tag') AS agent_tag,
   'cpu' AS device_type,
   p.id AS device_id,
   CONCAT(COALESCE(mf.name, ''), ' ', p.designation) AS device_name,
   COALESCE(ip.serial, '') AS serial_number
FROM glpi_computers c
LEFT JOIN glpi_agents a ON a.items_id = c.id AND a.itemtype = 'Computer'
JOIN glpi_items_deviceprocessors ip ON ip.items_id = c.id AND ip.itemtype = 'Computer'
JOIN glpi_deviceprocessors p ON p.id = ip.deviceprocessors_id
LEFT JOIN glpi_manufacturers mf ON mf.id = p.manufacturers_id

UNION ALL

SELECT
   c.id AS computer_id,
   c.name AS computer_name,
   COALESCE(NULLIF(a.tag, ''), 'No tag') AS agent_tag,
   'gpu' AS device_type,
   g.id AS device_id,
   CONCAT(COALESCE(mf.name, ''), ' ', g.designation) AS device_name,
   COALESCE(ig.serial, '') AS serial_number
FROM glpi_computers c
LEFT JOIN glpi_agents a ON a.items_id = c.id AND a.itemtype = 'Computer'
JOIN glpi_items_devicegraphiccards ig ON ig.items_id = c.id AND ig.itemtype = 'Computer'
JOIN glpi_devicegraphiccards g ON g.id = ig.devicegraphiccards_id
LEFT JOIN glpi_manufacturers mf ON mf.id = g.manufacturers_id;
"""

def load_query(filepath: str, default_query: str) -> str:
    if os.path.exists(filepath):
        try:
            with open(filepath, 'r', encoding='utf-8') as f:
                logging.info(f"Загружен SQL-запрос из смонтированного файла: {filepath}")
                return f.read()
        except Exception as e:
            logging.error(f"Ошибка чтения {filepath}, будет использован дефолтный запрос: {e}")
    return default_query

# Итоговый MySQL SQL запрос
FETCH_MYSQL_QUERY = load_query(MYSQL_QUERY_FILEPATH, DEFAULT_FETCH_MYSQL_QUERY)

# PG SQL Запрос для last state
FETCH_PG_LAST_STATES = """
SELECT
    computer_id, computer_name, agent_tag, device_type, device_id,
    device_name, serial_number, event_type, detected_at
FROM hardware_history
ORDER BY computer_id, detected_at DESC;
"""

# PG SQL Запрос для insert в таблицу hardware_history
INSERT_PG_HISTORY = """
INSERT INTO hardware_history
(computer_id, computer_name, agent_tag, device_type, device_id, device_name, serial_number, event_type, detected_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
"""

FETCH_HARDWARE_HISTORY_PG_QUERY = """
    SELECT computer_id, computer_name, agent_tag, device_type, device_id, 
           device_name, serial_number, event_type, detected_at
    FROM hardware_history
    ORDER BY computer_id, detected_at DESC, device_type;
"""


# Подключение к БД
@contextmanager
def get_mysql_connection():
    conn = mysql.connector.connect(
        host=MYSQL_HOST, port=MYSQL_PORT,
        user=MYSQL_USER, password=MYSQL_PASS, database=MYSQL_DB
    )
    try:
        yield conn
    finally:
        conn.close()

@contextmanager
def get_pg_connection():
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, user=PG_USER, password=PG_PASS, dbname=PG_DB
    )
    try:
        yield conn
    finally:
        conn.close()

# Если тега нет или он пуст, подставлять значения из DEFAULT_TAG_VALUE ('No tag')
def ensure_agent_tag(tag_value: str) -> str:
    if not tag_value or not str(tag_value).strip():
        return DEFAULT_TAG_VALUE
    return str(tag_value).strip()