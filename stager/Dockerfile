FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY alembic.ini .
COPY migrations ./migrations
COPY stager ./stager

# OpenShift runs containers with an arbitrary UID in group 0.
RUN useradd --create-home --uid 10001 --gid 0 appuser
USER 10001

CMD ["python", "-m", "stager", "migrate"]
