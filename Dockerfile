FROM python:3.11-slim

WORKDIR /app

ARG APP_UID=1000
ARG APP_GID=1000

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

COPY requirements.txt /app/
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY --chown=${APP_UID}:${APP_GID} /app/main.py /app/settings.py /app/

RUN chmod 0444 /app/main.py /app/settings.py

USER ${APP_UID}:${APP_GID}

CMD ["python", "/app/main.py"]
