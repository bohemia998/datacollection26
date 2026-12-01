# Airflow image + Playwright + Chromium for the AniList pipeline.
FROM apache/airflow:3.1.8-python3.12

# 1. Python packages, installed as the airflow user (required by the image)
USER airflow
RUN pip install --no-cache-dir "playwright>=1.45" "pandas>=2.0" "matplotlib>=3.8" \
 && python -c "import os, playwright; print(os.path.dirname(os.path.dirname(playwright.__file__)))" > /tmp/pw_site

# 2. System libraries Chromium needs (apt-get, so it must run as root).
# libatomic1 goes first: on ARM machines (Apple M1/M2) Playwright's own
# node driver can't start without it.
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends libatomic1 \
 && PYTHONPATH="$(cat /tmp/pw_site)" python -m playwright install-deps chromium \
 && rm -rf /var/lib/apt/lists/*

# 3. The browser itself, into the airflow user's cache
USER airflow
RUN python -m playwright install chromium
