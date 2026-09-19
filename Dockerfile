FROM python:3.13-slim

WORKDIR /runner

COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt

RUN python -m pip install --no-cache-dir typing-extensions

# Copia tutta la cartella app
COPY updatesaver/ ./updatesaver/
COPY saveupdates.py .

# Copia eventuali configurazioni non sensibili
ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/runner

CMD ["python", "saveupdates.py", "--save-folder", "/data"]