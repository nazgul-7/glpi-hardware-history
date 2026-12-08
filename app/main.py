import datetime
import requests
import html
import re
from psycopg2 import sql
from psycopg2.extras import RealDictCursor, execute_batch
from settings import *
from zoneinfo import ZoneInfo

_CTRL = re.compile(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]')

def esc(value, max_len=255) -> str:
    """Безопасное экранирование данных, полученных из GLPI,
    перед вставкой в HTML / Confluence Storage Format.
    Удаляет управляющие символы, ограничивает длину
    и экранирует HTML/XML-спецсимволы.
    """
    s = _CTRL.sub('', str(value if value is not None else ''))[:max_len]
    return html.escape(s, quote=True)


def fetch_current_glpi_state() -> dict:
    """Выгружает текущие компоненты из GLPI (MySQL).

    Проходит по выгруженным строкам, нормализует тег агента через ensure_agent_tag() и упаковывает всё в словарь current_set.
    Одинаковые компоненты группируются по:
    computer_id + device_type + device_name + serial_number.
    Для каждой группы считается количество записей.
    :return: Словарь с текущими компонентами и количеством по каждому компоненту.
    """
    logging.info("Подключение к MySQL (GLPI)...")
    with get_mysql_connection() as mysql_conn:
        with mysql_conn.cursor(dictionary=True) as cursor:
            cursor.execute(FETCH_MYSQL_QUERY)
            items = cursor.fetchall()

    current_set = {}

    for item in items:
        item['agent_tag'] = ensure_agent_tag(item.get('agent_tag'))
        item['serial_number'] = item.get('serial_number') or ''
        key = (
            item['computer_id'],
            item['device_type'],
            item['device_name'],
            item['serial_number']
        )
        if key not in current_set:
            current_set[key] = {
                'item': item,
                'count': 0
            }
        current_set[key]['count'] += 1
    return current_set



def fetch_last_pg_state() -> dict:
    """Выгружает последние известные состояния компонентов из PostgreSQL.

    Собирает словарь last_states с такими же составными ключами, как и у current_set, для сопоставления данных.
    Происходит подсчет актуального количества компонентов: если событие 'INITIAL' или 'ADDED' , то +1, если событие REMOVED, то -1.
    :return: Словарь с последними записанными состояниями компонентов и актуальным количеством по каждому компоненту.
    """
    logging.info("Подключение к PostgreSQL (чтение)...")

    with get_pg_connection() as pg_conn:
        with pg_conn.cursor(cursor_factory=RealDictCursor) as pg_cursor:
            pg_cursor.execute(FETCH_PG_LAST_STATES)
            items = pg_cursor.fetchall()

    last_states = {}

    for item in items:
        item['serial_number'] = item.get('serial_number') or ''
        item['device_name'] = item.get('device_name') or ''
        key = (
            item['computer_id'],
            item['device_type'],
            item['device_name'],
            item['serial_number']
        )

        if key not in last_states:
            last_states[key] = {
                'item': item,
                'count': 0
            }

        if item['event_type'] in ('INITIAL', 'ADDED'):
            last_states[key]['count'] += 1

        elif item['event_type'] == 'REMOVED':
            last_states[key]['count'] -= 1

    return last_states


def init_pg_schema() -> None:
    """Гарантирует существование таблицы в PostgreSQL"""
    with get_pg_connection() as pg_conn:
        with pg_conn.cursor() as pg_cursor:
            pg_cursor.execute(sql.SQL("""
            CREATE TABLE IF NOT EXISTS hardware_history (
                id SERIAL PRIMARY KEY,
                computer_id INT NOT NULL,
                computer_name VARCHAR(255) NOT NULL,
                agent_tag VARCHAR(255) NOT NULL DEFAULT {},
                device_type VARCHAR(50) NOT NULL,
                device_id INT NOT NULL,
                device_name VARCHAR(255),
                serial_number VARCHAR(255),
                event_type VARCHAR(20) NOT NULL CHECK (event_type IN ('INITIAL', 'ADDED', 'REMOVED')),
                detected_at TIMESTAMPTZ NOT NULL
            );
            """).format(sql.Literal(DEFAULT_TAG_VALUE)))
            pg_conn.commit()

def calculate_hardware_diff(
        current_set: dict,
        last_states: dict,
        now: datetime.datetime
) -> tuple[list[tuple], set[tuple[str, int]]]:
    """Сравнивает текущее состояние и последнее.

    Сверяет GLPI → Postgres: Если компонента не было или он был удален (REMOVED), помечает её как ADDED. Если компонент тот же, но изменился agent_tag, добавляет пару (new_tag, computer_id) в множество tags_to_update.
    Сверяет Postgres → GLPI: Если компонент был в прошлый раз (INITIAL/ADDED), но пропала из GLPI, формирует запись со event_type REMOVED.
    Если БД пуста: Клеймит все текущие компоненты статусом INITIAL.
    :param current_set: Текущие компоненты из GLPI.
    :param last_states: Последние известные состояния из PostgreSQL.
    :param now: Текущее время проведения синхронизации.
    :return: Кортеж из списка записей для вставки и множества тегов для обновления.
    """
    records_to_insert = []
    tags_to_update = set()  # Используем set, чтобы избегать дубликатов UPDATE на одну и ту же ПК

    # Первичная инициализация
    if not last_states:
        logging.info("База истории пуста. Первичная инициализация (INITIAL)...")

        for group in current_set.values():
            item = group['item']
            count = group['count']

            for _ in range(count):
                records_to_insert.append((
                    item['computer_id'], item['computer_name'], item['agent_tag'],
                    item['device_type'], item['device_id'], item['device_name'],
                    item['serial_number'], 'INITIAL', now
                ))

        return records_to_insert, tags_to_update

    # Проверяем текущие компоненты из GLPI
    for key, current_group in current_set.items():
        item = current_group['item']
        current_count = current_group['count']

        previous_group = last_states.get(key)
        # Такого компонента раньше не было
        if not previous_group:
            for _ in range(current_count):
                records_to_insert.append((
                    item['computer_id'], item['computer_name'], item['agent_tag'],
                    item['device_type'], item['device_id'], item['device_name'],
                    item['serial_number'], 'ADDED', now
                ))
            continue

        previous_count = previous_group['count']

        # Компонентов стало больше
        if current_count > previous_count:
            if previous_count >= 0:
                diff = current_count - previous_count
            else:
                logging.warning(f"Некорректная история: есть REMOVED для компонента {key}, но нет записи об INITIAL и ADDED")
                diff = current_count

            for _ in range(diff):
                records_to_insert.append((
                    item['computer_id'], item['computer_name'], item['agent_tag'],
                    item['device_type'], item['device_id'], item['device_name'],
                    item['serial_number'], 'ADDED', now
                ))

        # Компонентов стало меньше
        elif current_count < previous_count:
            diff = previous_count - current_count
            last_item = previous_group['item']

            for _ in range(diff):
                records_to_insert.append((
                    last_item['computer_id'], last_item['computer_name'], item['agent_tag'],
                    last_item['device_type'], last_item['device_id'], last_item['device_name'],
                    last_item['serial_number'], 'REMOVED', now
                ))

        # Количество не изменилось, проверяем только тег
        if (
                current_count == previous_count
                and ensure_agent_tag(previous_group['item'].get('agent_tag')) != item['agent_tag']
        ):
            logging.info(
                "Обновление тега агента для %r: %r -> %r",
                item['computer_name'], previous_group['item'].get('agent_tag'), item['agent_tag']
            )
            tags_to_update.add((item['agent_tag'], item['computer_id']))

    # Проверяем компоненты, которые полностью исчезли из GLPI
    for key, previous_group in last_states.items():
        if key in current_set:
            continue

        last_item = previous_group['item']
        previous_count = previous_group['count']

        current_tag = ensure_agent_tag(last_item.get('agent_tag'))

        for _ in range(previous_count):
            records_to_insert.append((
                last_item['computer_id'], last_item['computer_name'], current_tag,
                last_item['device_type'], last_item['device_id'], last_item['device_name'],
                last_item['serial_number'], 'REMOVED', now
            ))
    return records_to_insert, tags_to_update



def save_hardware_changes(
        records_to_insert: list[tuple],
        tags_to_update: set[tuple[str, int]]
) -> bool:
    """Записывает обновленные теги и новые записи истории в PostgreSQL.

    Сначала обновляет теги у изменивших положение компьютеров (UPDATE), а затем пачкой вставляет новые события истории через execute_batch().
    Возвращает True, если были реальные изменения, и False, если ничего не менялось
    :param records_to_insert: Список кортежей записей для вставки в историю.
    :param tags_to_update: Множества тегов для обновления.
    :return: True, если были реальные изменения, и False, если ничего не менялось.
    """
    if not records_to_insert and not tags_to_update:
        logging.info("Изменений в PostgreSQL не обнаружено.")
        return False

    logging.info("Запись изменений в PostgreSQL...")
    with get_pg_connection() as pg_conn:
        with pg_conn.cursor() as pg_cursor:

            # Обновляем изменившиеся теги
            for new_tag, computer_id in tags_to_update:
                pg_cursor.execute(
                    "UPDATE hardware_history SET agent_tag = %s WHERE computer_id = %s;",
                    (new_tag, computer_id)
                )

            # Вставляем новые записи событий (INITIAL / ADDED / REMOVED)
            if records_to_insert:
                execute_batch(pg_cursor, INSERT_PG_HISTORY, records_to_insert)
                logging.info(f"Зафиксировано и записано изменений: {len(records_to_insert)}")

            pg_conn.commit()

    return True


def sync() -> bool:
    """ Выполняет главную логику синхронизации баз данных.

    Инициализирует схему, запрашивает данные из GLPI и PostgreSQL,
    вычисляет разницу и сохраняет изменения.
    :return: True, если были внесены изменения, иначе False.
     """
    # Инициализация таблицы и чтение данных из обеих баз
    init_pg_schema()
    current_set = fetch_current_glpi_state()
    last_states = fetch_last_pg_state()

    # Сравнивает состояние
    now = datetime.datetime.now(datetime.timezone.utc)
    records_to_insert, tags_to_update = calculate_hardware_diff(current_set, last_states, now)

    # Защита от массовых ложных REMOVED
    removed = sum(1 for r in records_to_insert if r[7] == 'REMOVED')
    known = sum(g['count'] for g in last_states.values() if g['count'] > 0)

    if known and removed / known > MAX_REMOVED_RATIO:
        logging.error("Аномалия: удалено %d из %d компонентов, запись отменена. Допустимый порог удалений: %.0f%%", removed, known, MAX_REMOVED_RATIO * 100)
        sys.exit(2)

    # Сохранение результатов и получение флага изменений
    has_changes = save_hardware_changes(records_to_insert, tags_to_update)

    return has_changes




def fetch_hardware_history() -> list[dict]:
    """Выгружает всю историю комплектующих из PostgreSQL.

    :return: Список словарей с полной историей из базы данных."""
    with get_pg_connection() as pg_conn:
        with pg_conn.cursor(cursor_factory=RealDictCursor) as pg_cursor:
            pg_cursor.execute(FETCH_HARDWARE_HISTORY_PG_QUERY)
            return pg_cursor.fetchall()


def group_history_by_tags(rows: list[dict]) -> dict[str, dict[str, list[dict]]]:
    """Группирует записи истории по схеме: tags -> computers -> rows.

    :param rows: Записи истории комплектующих из базы данных.
    :return: Иерархически сгруппированный словарь с данными."""
    tags_summary = {}
    for row in rows:
        tag = ensure_agent_tag(row.get('agent_tag'))
        comp_name = row['computer_name']

        tags_summary.setdefault(tag, {}).setdefault(comp_name, []).append(row)

    return tags_summary


def render_computer_rows_html(comp_name: str, tag_name: str, historical_devices: list[dict]) -> str:
    """Генерирует HTML-строки для всех комплектующих одного ПК.

    :param comp_name: Имя компьютера.
    :param tag_name: Название тега агента.
    :param historical_devices: Список устройств и их истории для данного ПК.
    :return: Сформированный HTML-код строк таблицы
    """
    # Группируем историю по каждому комплектующему
    devices_groups = {}
    for item in historical_devices:
        key = (item['device_type'], item['device_name'], item['serial_number'])
        devices_groups.setdefault(key, []).append(item)

    # Оставляем последние N событий для каждого комплектующего
    sorted_devices = []
    for devices in devices_groups.values():
        devices = sorted(devices, key=lambda x: x['detected_at'], reverse=True)
        sorted_devices.extend(devices[:CONFLUENCE_MAX_HISTORY_PER_DEVICE])

    sorted_devices.sort(key=lambda x: (x['device_type'], x['detected_at']))

    total_changes = sum(1 for item in sorted_devices if item['event_type'] in ('ADDED', 'REMOVED'))

    comp_name_e = esc(comp_name)
    tag_e = esc(tag_name, max_len=64)

    rows_html = []
    first_row = True

    for dev in sorted_devices:
        event = dev['event_type']

        device_name_e = esc(dev.get('device_name'))

        if event == 'ADDED':
            event_badge = '<span style="color: green; font-weight: bold;"> ADDED</span>'
            device_name_styled = device_name_e

        elif event == 'REMOVED':
            event_badge = '<span style="color: red; font-weight: bold;"> REMOVED</span>'
            device_name_styled = f'<del style="color: gray;">{device_name_e}</del>'

        else:
            event_badge = '<span style="color: gray;"> INITIAL</span>'
            device_name_styled = device_name_e

        device_type_label = (esc(str(dev['device_type']).upper(), max_len=50) if dev['device_type'] else '')
        serial = esc(dev['serial_number']) if dev['serial_number'] else '<i>н/д</i>'

        date_str = dev['detected_at'].astimezone(ZoneInfo(REPORT_TIMEZONE)).strftime('%Y-%m-%d %H:%M')

        row_content = "<tr>"

        # Первая ячейка с rowspan только для первой строки комплектующего (левая ячейка таблицы создается только на первой итерации и дальше растягивается)
        if first_row:
            row_content += f"""<td rowspan="{len(sorted_devices)}" style="vertical-align: top;">
                <b>{comp_name_e}</b><br />
                <small style="color: gray;">(Всего изменений: {total_changes})</small><br />
                <code style="font-size: 11px; background-color: #f4f5f7;">tag: {tag_e}</code>
            </td>"""

            first_row = False

        row_content += f"""
            <td>{device_type_label}</td>
            <td>{event_badge}</td>
            <td>{device_name_styled}</td>
            <td><code>{serial}</code></td>
            <td>{date_str}</td>
        </tr>"""

        rows_html.append(row_content)

    return "".join(rows_html)


def generate_confluence_html() -> str | None:
    """ Собирает итоговый Confluence HTML-отчет.

    Пробегается по сгруппированным тегам, оборачивает каждый тег в раскрыющийся спойлер и вставляет в него таблицы со строками от render_computer_rows_html().
    :return: Итоговая HTML-разметка отчета для Confluence.
    """
    all_history_rows = fetch_hardware_history()
    tags_summary = group_history_by_tags(all_history_rows)

    html = [
        f"<p><i>Отчет обновлен: {datetime.datetime.now(ZoneInfo(REPORT_TIMEZONE)).strftime('%Y-%m-%d %H:%M:%S')} ({REPORT_TIMEZONE})</i></p>",
        "<h2>Хронологический отчет по комплектующим (группировка по тегам)</h2>"
    ]

    for tag_name, computers in sorted(tags_summary.items()):
        html.append(f"""
        <ac:structured-macro ac:name="expand">
            <ac:parameter ac:name="title">Тег: {esc(tag_name, max_len=64)} (Машин в группе: {len(computers)})</ac:parameter>
            <ac:rich-text-body>
                <table>
                    <thead>
                        <tr>
                            <th>Имя машины / Агент</th>
                            <th>Тип компонента</th>
                            <th>Статус события</th>
                            <th>Компонент</th>
                            <th>Серийный номер</th>
                            <th>Дата изменения</th>
                        </tr>
                    </thead>
                    <tbody>
        """)

        for comp_name, historical_devices in sorted(computers.items()):
            html.append(render_computer_rows_html(comp_name, tag_name, historical_devices))

        html.append("</tbody></table></ac:rich-text-body></ac:structured-macro><p></p>")

    html_content = "".join(html)

    if len(html_content.encode("utf-8")) > CONFLUENCE_MAX_REPORT_SIZE:
        logging.error("Размер отчёта превышает лимит: %d байт (максимум %d байт).",
                      len(html_content.encode("utf-8")),CONFLUENCE_MAX_REPORT_SIZE)
        return None

    return html_content



def update_confluence_page(html_content: str) -> bool:
    """Обновляет отчет в Confluence через REST API.

    :param html_content: Итоговая HTML-разметка для сохранения на странице.
    :return: True, если страница успешно обновлена, иначе False.
    """
    headers = {
        "Authorization": f"Bearer {CONFLUENCE_TOKEN}",
        "Content-Type": "application/json"
    }
    url = f"{CONFLUENCE_URL}/rest/api/content/{CONFLUENCE_PAGE_ID}"

    with requests.Session() as session:
        session.headers.update(headers)
        for attempt in range(3):
            try:
                resp = session.get(url, timeout=(5, 30))
                resp.raise_for_status()

                page_data = resp.json()
                title = page_data['title']
                current_version = page_data['version']['number']

                payload = {
                    "id": CONFLUENCE_PAGE_ID,
                    "type": "page",
                    "title": title,
                    "version": {"number": current_version + 1},
                    "body": {
                        "storage": {
                            "value": html_content,
                            "representation": "storage"
                        }
                    }
                }

                put_resp = session.put(url, json=payload, timeout=(5, 60))

                if put_resp.status_code == 409:
                    logging.warning(f"[Confluence] Конфликт версий (409). Повторная попытка {attempt + 1}/3...")
                    continue

                if put_resp.ok:
                    logging.info(f"[Confluence] Страница '{title}' успешно обновлена! Версия: {current_version + 1}")
                    return True

                logging.error("[Confluence Error] PUT: HTTP %s. Ответ: %s", put_resp.status_code, put_resp.text)
                return False

            except requests.RequestException as e:
                logging.error(f"[Confluence Error] Ошибка запроса (попытка {attempt + 1}/3): {e}")
                return False

            except (ValueError, KeyError, TypeError) as e:
                logging.error(f"[Confluence Error] Ошибка обработки ответа: {e}")
                return False

    logging.error("[Confluence Error] Не удалось обновить страницу после 3 попыток из-за конфликта версий.")
    return False



if __name__ == "__main__":
    if ENABLE_CONFLUENCE_REPORT and not CONFLUENCE_TOKEN:
        logging.error("[Confluence] Не задан CONFLUENCE_TOKEN.")
        sys.exit(1)
    logging.info("1. Запуск синхронизации...")
    changed = sync()
    if not ENABLE_CONFLUENCE_REPORT:
        logging.info("2. Генерация и публикация отчета Confluence отключены.")
    else:
        if FORCE_CONFLUENCE_UPDATE:
            logging.info("Флаг FORCE_CONFLUENCE_UPDATE включен. Принудительный запуск обновления Confluence...")
        if changed or FORCE_CONFLUENCE_UPDATE:
            logging.info("2. Перегенерация отчета и отправка в Confluence...")
            html_content = generate_confluence_html()
            if html_content is None:
                logging.error("[Confluence] Отчет не сформирован. Публикация отменена.")
                sys.exit(1)
            if not update_confluence_page(html_content):
                logging.error("[Confluence] Публикация отчета завершилась ошибкой.")
                sys.exit(1)
        else:
            logging.info("2. Изменений нет. Публикация отменена.")
